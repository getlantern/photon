package transport

import (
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
// owner (UDPServer.Nudge).
func (c *Conn) NoteRead(id uint64) {
	c.readsMu.Lock()
	defer c.readsMu.Unlock()
	if _, listed := c.readsSet[id]; listed {
		return
	}
	if c.readsSet == nil {
		c.readsSet = make(map[uint64]struct{})
	}
	c.readsSet[id] = struct{}{}
	c.readsDue = append(c.readsDue, id)
}

// processReads accounts for the listed streams' reads, as an owner-side read
// would have: window growth, credit, and release once a stream is done. It
// reports whether it did anything a waiter might care about.
func (c *Conn) processReads(now time.Time) bool {
	c.readsMu.Lock()
	due := c.readsDue
	c.readsDue = nil
	clear(c.readsSet)
	c.readsMu.Unlock()
	if len(due) == 0 {
		return false
	}
	if c.check() != nil {
		// The connection has ended: what remains is completed receive
		// storage, released once the application has read it all.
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
		if offset := s.receive.Offset(); offset > s.readSeen {
			n := offset - s.readSeen
			s.readSeen = offset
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
	return true
}

// ReceiveError converts an error from stream id's receive state to the one
// the application sees: a peer reset becomes a StreamError.
func ReceiveError(id uint64, err error) error { return receiveStreamError(id, err) }

// CompleteRead releases stream id's completed receive storage, kept after the
// connection ended (completedReads), once the application has read it to its
// terminal state, as an owner-side read reaching it would have. Call it on
// the owner, or after the owner has stopped under the caller's serialization.
func (c *Conn) CompleteRead(id uint64) {
	s := c.completedReads[id]
	if s == nil || !s.receive.Drained() {
		return
	}
	delete(c.completedReads, id)
	if s.onRelease != nil {
		_, err := s.receive.Read(nil)
		s.notifyRelease(receiveStreamError(id, err))
	}
}
