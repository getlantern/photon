package quic

import (
	"context"
	"errors"
	"sync"

	engineStream "github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/transport"
)

// Staged writes (docs/ASYNC_WRITES.md, phase 1b). Write copies into a
// per-stream staging buffer and nudges the connection's owner instead of
// waiting for it; the owner moves staged bytes into the engine before its next
// send pass. Writes that pile up while the owner runs leave together, growing
// one frame (Conn.extendQueuedStream in the engine) instead of a packet each.
const (
	// streamStagingCap bounds a stream's staged bytes (maintainer decision).
	// There is no connection-wide cap: one that bounds the total must make
	// some streams wait on others, so streams the peer has stopped reading
	// would stall writes on streams it does read. Staging is bounded by this
	// cap times the streams being written, the bytes blocked Writes once held
	// in application buffers.
	streamStagingCap = 64 << 10
	drainStreamTurn  = 32 << 10 // per stream per owner turn
	// largeWrite is the size from which Write commits directly instead of
	// staging: such a write fills whole packets on its own.
	largeWrite = 32 << 10
)

// stagingBuffers recycles per-stream staging buffers: a stream takes one when
// it first stages bytes and returns it when they have all been drained, so an
// idle stream holds none and a busy one doesn't allocate per write.
var stagingBuffers = sync.Pool{New: func() any { return new([streamStagingCap]byte) }}

// releaseStagingLocked returns s's emptied staging buffer to the pool.
func (s *SendStream) releaseStagingLocked() {
	if s.st.buf != nil && len(s.st.buf) == 0 && cap(s.st.buf) == streamStagingCap {
		stagingBuffers.Put((*[streamStagingCap]byte)(s.st.buf[:streamStagingCap]))
	}
	s.st.buf = nil
}

// connStaging is a connection's staged-write state. One mutex guards it and
// every stream's streamStaging, so a writer checks for room and captures the
// stream's room channel in one critical section: no release can fall between
// its check and its wait.
type connStaging struct {
	mu         sync.Mutex
	dirty      []*SendStream // runnable, in the order marked
	parked     []*SendStream // waiting on credit or send-queue room
	registered bool          // owner only: drainStaged is registered
	// ended is set by the drain that finds the connection ended. Writers
	// check it in the same critical section that stages, so nothing is staged
	// after that last drain, which nothing would ever discard.
	ended bool
}

// streamStaging is one stream's staged writes, guarded by connStaging.mu.
type streamStaging struct {
	buf           []byte
	finRequested  bool // Close asked for FIN after buf
	dirty, parked bool
	room          chan struct{} // closed when the stream's room appears
}

func (s *streamStaging) roomLocked() chan struct{} {
	if s.room == nil {
		s.room = make(chan struct{})
	}
	return s.room
}

// signalLocked wakes writers waiting for room on s.
func (c *connStaging) signalLocked(s *SendStream) {
	if s.st.room != nil {
		close(s.st.room)
		s.st.room = nil
	}
}

func (c *connStaging) markDirtyLocked(s *SendStream) {
	if !s.st.dirty {
		s.st.dirty = true
		c.dirty = append(c.dirty, s)
	}
}

// pendingLocked reports whether s still has staged bytes or a staged FIN.
func (s *SendStream) pendingLocked() bool { return len(s.st.buf) != 0 || s.st.finRequested }

func (s *SendStream) stagedPending() bool {
	st := &s.conn.staging
	st.mu.Lock()
	defer st.mu.Unlock()
	return s.pendingLocked()
}

// discardStagedLocked drops s's staged bytes and FIN, releasing their room.
func (c *connStaging) discardStagedLocked(s *SendStream) {
	if !s.pendingLocked() {
		return
	}
	s.st.buf, s.st.finRequested = s.st.buf[:0], false
	s.releaseStagingLocked()
	c.signalLocked(s)
}

// registerDrain installs the connection's drain function on the owner. Call
// it on the owner.
func (c *Conn) registerDrain() {
	if !c.staging.registered {
		c.staging.registered = true
		c.raw.SetDrain(c.drainStaged)
	}
}

// drainStaged runs on the owner: it commits dirty streams' staged bytes in the
// order they were marked, and retries parked ones, within budget.
func (c *Conn) drainStaged(budget int) (used int, more, parked bool) {
	st := &c.staging
	if c.raw.Err() != nil {
		// The connection has ended: nothing staged can be sent. Release it
		// all and wake its writers, so a retained Conn holds no buffers.
		st.mu.Lock()
		st.ended = true
		for _, list := range [][]*SendStream{st.dirty, st.parked} {
			for _, s := range list {
				s.st.dirty, s.st.parked = false, false
				st.discardStagedLocked(s)
			}
		}
		st.dirty, st.parked = nil, nil
		st.mu.Unlock()
		return 0, false, false
	}
	st.mu.Lock()
	work := make([]*SendStream, 0, len(st.dirty)+len(st.parked))
	for _, list := range [][]*SendStream{st.dirty, st.parked} {
		for _, s := range list {
			if s.st.dirty || s.st.parked {
				s.st.dirty, s.st.parked = false, false
				work = append(work, s)
			}
		}
	}
	st.dirty, st.parked = nil, nil
	st.mu.Unlock()
	for i, s := range work {
		if used >= budget {
			st.mu.Lock()
			for _, rest := range work[i:] {
				st.markDirtyLocked(rest)
			}
			st.mu.Unlock()
			return used, true, len(st.parked) != 0
		}
		n, runnable, blocked := c.drainStream(s, min(drainStreamTurn, budget-used))
		used += n
		st.mu.Lock()
		switch {
		case runnable:
			st.markDirtyLocked(s)
			more = true
		case blocked && !s.st.parked && !s.st.dirty:
			s.st.parked = true
			st.parked = append(st.parked, s)
		}
		st.mu.Unlock()
	}
	st.mu.Lock()
	parked = len(st.parked) != 0
	st.mu.Unlock()
	return used, more, parked
}

// drainStream commits up to limit of s's staged bytes, and its FIN once every
// byte is committed. It runs on the owner. It reports the bytes committed and
// whether work remains that is runnable (limit reached) or blocked (credit or
// queue room). A stream whose sending has ended has its staging discarded.
func (c *Conn) drainStream(s *SendStream, limit int) (committed int, runnable, blocked bool) {
	st := &c.staging
	st.mu.Lock()
	data, fin := s.st.buf, s.st.finRequested
	st.mu.Unlock()
	if len(data) == 0 && !fin {
		return 0, false, false
	}
	if s.released || s.rejected.Load() {
		st.mu.Lock()
		st.discardStagedLocked(s)
		st.mu.Unlock()
		return 0, false, false
	}
	end := min(len(data), limit)
	finNow := fin && end == len(data)
	var err error
	for committed < end || (finNow && committed == end && err == nil) {
		var n int
		n, err = c.raw.WriteStream(s.id, data[committed:end], finNow)
		committed += n
		if err != nil || (n == 0 && committed < end) || committed == end {
			break
		}
	}
	finDone := finNow && committed == len(data) && err == nil
	blocked = errors.Is(err, engineStream.ErrWouldBlock)
	st.mu.Lock()
	defer st.mu.Unlock()
	if committed > 0 {
		n := copy(s.st.buf, s.st.buf[committed:])
		s.st.buf = s.st.buf[:n]
	}
	if finDone {
		s.st.finRequested = false
	}
	if err != nil && !blocked {
		// Sending ended (reset, STOP_SENDING, rejection, a closed
		// connection): what's staged can never be sent.
		st.discardStagedLocked(s)
		return committed, false, false
	}
	if committed > 0 {
		st.signalLocked(s)
	}
	if len(s.st.buf) == 0 {
		s.releaseStagingLocked() // An idle stream holds no buffer.
	}
	if !s.pendingLocked() {
		return committed, false, false
	}
	if blocked || committed < limit {
		return committed, false, true
	}
	return committed, true, false
}

// writeStaged is Write for streams that stage (see syncWrites): it stages what
// fits, nudges the owner, and waits only for room.
func (s *SendStream) writeStaged(p []byte) (int, error) {
	if err := s.deadline.run(s.gate.acquire); err != nil {
		return 0, s.preferEnded(err)
	}
	defer s.gate.release()
	if s.rejected.Load() {
		return 0, Err0RTTRejected
	}
	if s.closed {
		return 0, ErrStreamClosed
	}
	total := 0
	st := &s.conn.staging
	err := s.deadline.run(func(ctx context.Context) error {
		for {
			// An expired deadline fails the write before anything is staged,
			// whether or not there is room; an ended stream reports why.
			if ended := s.sendEnded(); ended != nil {
				return ended
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			st.mu.Lock()
			if st.ended {
				st.mu.Unlock()
				return s.connectionEnded()
			}
			room := streamStagingCap - len(s.st.buf)
			added := 0
			if room > 0 {
				added = min(room, len(p)-total)
				if s.st.buf == nil {
					s.st.buf = stagingBuffers.Get().(*[streamStagingCap]byte)[:0]
				}
				s.st.buf = append(s.st.buf, p[total:total+added]...)
				total += added
				st.markDirtyLocked(s)
			}
			var roomSignal chan struct{}
			if total < len(p) {
				roomSignal = s.st.roomLocked()
			}
			st.mu.Unlock()
			// Nudge before waiting: a first write larger than the cap must
			// tell the owner there is something to drain.
			if added > 0 {
				s.conn.server.Nudge(s.conn.raw)
			}
			if total == len(p) {
				return nil
			}
			select {
			case <-roomSignal:
			case <-ctx.Done():
				return ctx.Err()
			case <-s.sendContext.Done():
			case <-s.conn.ctx.Done():
			}
		}
	})
	return total, s.preferEnded(s.conn.connectionError(err))
}

// closeStaged is Close for streams that stage: it requests FIN after staged
// bytes, marks the stream dirty even if nothing else is staged (the owner
// drains only dirty streams), and ends the send context at once.
func (s *SendStream) closeStaged() error {
	if err := s.deadline.run(s.gate.acquire); err != nil {
		if err = s.preferEnded(err); errors.Is(err, ErrStreamClosed) {
			return nil
		}
		return err
	}
	defer s.gate.release()
	if s.rejected.Load() {
		return Err0RTTRejected
	}
	if s.closed {
		return nil
	}
	err := s.deadline.run(func(ctx context.Context) error {
		if ended := s.sendEnded(); ended != nil {
			return ended
		}
		return ctx.Err()
	})
	if err != nil {
		return s.preferEnded(s.conn.connectionError(err))
	}
	st := &s.conn.staging
	st.mu.Lock()
	if st.ended {
		st.mu.Unlock()
		return s.connectionEnded()
	}
	s.st.finRequested = true
	st.markDirtyLocked(s)
	st.mu.Unlock()
	s.conn.server.Nudge(s.conn.raw)
	s.closed = true
	if s.cancelSend != nil {
		s.cancelSend(ErrStreamClosed)
	}
	return nil
}

// connectionEnded reports why sending ended once the connection's last drain
// has run: the stream's own cause if its send context has ended, else the
// connection's.
func (s *SendStream) connectionEnded() error {
	if err := s.sendEnded(); err != nil {
		return err
	}
	return s.conn.connectionError(transport.ErrEndpointClosed)
}
