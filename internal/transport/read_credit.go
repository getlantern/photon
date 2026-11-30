package transport

import (
	"io"
	"math"
	"time"

	"github.com/getlantern/photon/internal/stream"
)

// Asynchronous reads (docs/WAKEUPS.md, phase B). The application reads a
// stream's receive state directly, under the state's own lock
// (stream.Receive.ReadWait), instead of asking the owner. Consuming data owes
// the peer credit, which only the owner can grant, so the owner publishes,
// for each stream and for the connection, the consumption at which the next
// update falls due; a reader that reaches either, or that first finds the
// stream drained, lists the stream (NoteRead) and nudges the owner, which
// then does what an owner-side read did: grows the receive windows, grants
// credit and releases the stream if it is done.

// creditNudgeAt is the consumption at which updateReceiveCredit's rule (a new
// limit at least half a window beyond the current one) is first met: consumed
// + window - limit >= max(1, window/2).
func creditNudgeAt(limit, window uint64) uint64 {
	half := max(1, window/2)
	if limit+half < window {
		return 0
	}
	return limit + half - window
}

// publishReadTargets refreshes the credit targets readers compare against:
// s's own, disabled once its final size is known (no more MAX_STREAM_DATA
// follows), and the connection's. Owner only.
func (c *Conn) publishReadTargets(s *streamState) {
	if s != nil && s.receive != nil {
		if _, final := s.receive.FinalSize(); final {
			s.receive.SetNudge(math.MaxUint64)
		} else {
			s.receive.SetNudge(creditNudgeAt(s.receive.Limit(), s.window))
		}
	}
	window := c.streams.window
	if window == 0 {
		window = c.config.Parameters.InitialMaxData
	}
	c.streams.receive.SetNudge(creditNudgeAt(c.streams.receive.Limit(), window))
}

// StreamReceive returns stream id's receive state, for the application to
// read with ReadWait; nil for a send-only stream. Call it on the owner.
func (c *Conn) StreamReceive(id uint64) *stream.Receive {
	if s := c.streams.objects[id]; s != nil {
		return s.receive
	}
	return nil
}

// NoteRead lists stream id for the owner to account for what the application
// read from it. It is safe from any goroutine; the caller then nudges the
// owner (UDPServer.Nudge). It reports false once the connection has closed
// (stopReads), when nothing would process the note: the caller then
// completes the read itself (CompleteRead, serialized with the owner).
func (c *Conn) NoteRead(id uint64) bool {
	c.readsMu.Lock()
	defer c.readsMu.Unlock()
	if c.readsStopped {
		return false
	}
	if _, listed := c.readsSet[id]; listed {
		return true
	}
	if c.readsSet == nil {
		c.readsSet = make(map[uint64]struct{})
	}
	c.readsSet[id] = struct{}{}
	c.readsDue = append(c.readsDue, id)
	return true
}

// stopReads runs as the connection closes, after which no owner turn accounts
// for its reads: it refuses further notes (NoteRead) and completes the reads
// already listed, so every note is handled either here or by the reader that
// was refused. Owner only.
func (c *Conn) stopReads() {
	c.readsMu.Lock()
	c.readsStopped = true
	due := c.readsDue
	c.readsDue = nil
	clear(c.readsSet)
	c.readsMu.Unlock()
	for _, id := range due {
		c.CompleteRead(id)
	}
}

// processReads accounts for the listed streams' reads, as an owner-side read
// would have: window growth, credit, and release once a stream is done. It
// reports whether it did anything a waiter might care about.
func (c *Conn) processReads(now time.Time) bool {
	c.readsMu.Lock()
	due := c.readsDue
	c.readsDue = c.readsSpare[:0] // two arrays, swapped: no allocation per turn
	clear(c.readsSet)
	c.readsMu.Unlock()
	defer func() { c.readsSpare = due[:0] }()
	if len(due) == 0 {
		return false
	}
	if c.check() != nil {
		// The connection has ended: release what the application has read
		// to its end.
		for _, id := range due {
			c.CompleteRead(id)
		}
		return true
	}
	for _, id := range due {
		s := c.streams.objects[id]
		if s == nil || s.receive == nil {
			continue
		}
		// Only bytes read count toward window growth, never those a reset or
		// a discard skipped (receiveWindowSample).
		if read := s.receive.Consumed(); read > s.readSeen {
			n := read - s.readSeen
			s.readSeen = read
			if err := c.growReceiveWindows(s, int(min(n, math.MaxInt32)), now); err != nil {
				c.fail(err)
				return true
			}
		}
		if err := c.updateReceiveCredit(id, s); err != nil {
			return true
		}
		if err := c.autoReleaseStream(id); err != nil {
			return true
		}
	}
	// Connection credit is owed whatever became of the streams: one released
	// before this ran (by an ACK, say) still consumed it.
	_ = c.updateConnectionReceiveCredit(nil)
	// Publishing can lower a target (a window grown only up to its cap), and
	// a read racing that may already be past it without having nudged: grant
	// what is due now. Once is enough: a grant raises the target past it.
	for range 2 {
		if !c.readsPastTargets(due) {
			break
		}
		for _, id := range due {
			if s := c.streams.objects[id]; s != nil && s.receive != nil {
				_ = c.updateReceiveCredit(id, s)
			}
		}
		_ = c.updateConnectionReceiveCredit(nil)
	}
	return true
}

// readsPastTargets reports whether the connection's consumption, or that of
// one of the streams in ids, has reached its published target.
func (c *Conn) readsPastTargets(ids []uint64) bool {
	flow := c.streams.receive
	if flow.Consumed() >= flow.Nudge() {
		return true
	}
	for _, id := range ids {
		if s := c.streams.objects[id]; s != nil && s.receive != nil && s.receive.Offset() >= s.receive.Nudge() {
			return true
		}
	}
	return false
}

// CompleteRead releases stream id's receive storage once the connection has
// ended and the application has read the stream to its terminal state, as an
// owner-side read reaching it would have: storage kept for reading after the
// end (completedReads), or a stream the application drained before the owner
// accounted for it. It reports whether it released the stream. Call it on the
// owner, or after the owner has stopped under the caller's serialization.
func (c *Conn) CompleteRead(id uint64) bool {
	if s := c.completedReads[id]; s != nil {
		if !s.receive.Drained() {
			return false
		}
		delete(c.completedReads, id)
		if s.releaseWatched() {
			s.notifyRelease(c.readTerminalOf(id, s))
		}
		return true
	}
	s := c.streams.objects[id]
	if c.check() == nil || s == nil || s.receive == nil || !s.accepted || !s.receive.Drained() || (s.send != nil && !s.send.Complete()) {
		return false
	}
	c.releaseDrained(id, s)
	return true
}

// releaseDrained releases a stream the application has read to its end after
// the connection ended: it leaves the stream set, so no later path releases it
// again, and its release callback fires once.
func (c *Conn) releaseDrained(id uint64, s *streamState) {
	delete(c.streams.objects, id)
	if s.releaseWatched() {
		s.notifyRelease(c.readTerminalOf(id, s))
	}
}

// readTerminalOf is the error that ended reading a drained stream: EOF, or
// its reset or cancellation.
func (c *Conn) readTerminalOf(id uint64, s *streamState) error {
	if s.readTerminal != nil {
		return s.readTerminal
	}
	if _, err := s.receive.Read(make([]byte, 1)); err != nil {
		return receiveStreamError(id, err)
	}
	return io.EOF
}

// ReceiveError converts an error from stream id's receive state to the one
// the application sees: a peer reset becomes a StreamError.
func ReceiveError(id uint64, err error) error { return receiveStreamError(id, err) }
