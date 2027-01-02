package quic

import (
	"context"
	"errors"
	"sync"
	"time"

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

// stagingBlock is a pooled staging buffer; its slice spans the whole block.
type stagingBlock struct{ b []byte }

// Staging buffers come in size classes from minStaging to streamStagingCap,
// doubling. A stream takes the smallest that fits when it first stages bytes,
// moves to a larger one if more arrive before the drain, and returns it once
// everything is drained: an idle stream holds none, a busy one doesn't
// allocate per write, and a pool miss for a small message costs 4 KiB, not
// the whole cap.
const minStaging = 4 << 10

var stagingPools [5]sync.Pool // minStaging << i

func stagingClass(n int) int {
	class := 0
	for minStaging<<class < n {
		class++
	}
	return class
}

// getStaging returns a block of at least n bytes, n at most streamStagingCap.
func getStaging(n int) *stagingBlock {
	class := stagingClass(n)
	if b, ok := stagingPools[class].Get().(*stagingBlock); ok {
		return b
	}
	return &stagingBlock{b: make([]byte, minStaging<<class)}
}

func putStaging(b *stagingBlock) { stagingPools[stagingClass(len(b.b))].Put(b) }

// reserveStagingLocked makes room in s's staging buffer for n more bytes,
// taking a block, or a larger one, from the pools. A block a drain is reading
// outside the lock (draining) is retired, not pooled, until it finishes.
func (s *SendStream) reserveStagingLocked(n int) {
	need := len(s.st.buf) + n
	if s.st.block != nil && need <= len(s.st.block.b) {
		return
	}
	next := getStaging(need)
	kept := copy(next.b, s.st.buf)
	if old := s.st.block; old != nil {
		if s.st.draining && s.st.retired == nil {
			// The block of the drain's snapshot: only this first
			// replacement can be it.
			s.st.retired = old
		} else {
			putStaging(old)
		}
	}
	s.st.block, s.st.buf = next, next.b[:kept]
}

// endDrainLocked ends a drain's use of its snapshot of s's buffer, returning
// a block retired while it was in use.
func (s *SendStream) endDrainLocked() {
	s.st.draining = false
	if s.st.retired != nil {
		putStaging(s.st.retired)
		s.st.retired = nil
	}
}

// releaseStagingLocked returns s's emptied staging buffer to the pool.
func (s *SendStream) releaseStagingLocked() {
	if s.st.block != nil && len(s.st.buf) == 0 {
		putStaging(s.st.block)
	}
	s.st.block, s.st.buf = nil, nil
}

// connStaging is a connection's staged-write state. One mutex guards it and
// every stream's streamStaging, so a writer checks for room and captures the
// stream's room channel in one critical section: no release can fall between
// its check and its wait.
type connStaging struct {
	mu sync.Mutex
	// queue holds the streams with something staged, in the order each was
	// first marked; a stream keeps its place until it has nothing left, so
	// credit freed later goes to the stream that has waited longest.
	queue      []*SendStream
	registered bool // owner only: drainStaged is registered
	// changed records, for the current drain, a change waiters observe that
	// committed nothing: a boundary applied or staging discarded. Owner only.
	changed bool
	// ended is set by the drain that finds the connection ended. Writers
	// check it in the same critical section that stages, so nothing is staged
	// after that last drain, which nothing would ever discard.
	ended bool
}

// streamStaging is one stream's staged writes, guarded by connStaging.mu.
type streamStaging struct {
	buf   []byte
	block *stagingBlock // backs buf (pooled); nil when buf is
	// draining: the owner's drain is reading a snapshot of buf outside the
	// lock, so a block growth replaces is retired, not pooled, until the
	// drain is done with it (endDrainLocked).
	draining     bool
	retired      *stagingBlock
	finRequested bool          // Close asked for FIN after buf
	queued       bool          // on connStaging.queue
	room         chan struct{} // closed when the stream's room appears
	// A pending reliable boundary (SetReliableBoundary) lies boundary bytes
	// into buf: the drain commits exactly up to it, then sets the engine's
	// boundary, before committing anything after it.
	boundary    int
	hasBoundary bool
	// reset is a CancelWrite waiting for the staged prefix under the boundary
	// to be committed, so its RESET_STREAM_AT can protect it. Only the owner
	// sets it or reads its fields.
	reset *pendingReset
}

// pendingReset is a reliable reset waiting for its prefix. The owner
// accumulates the time the prefix has waited on the peer's credit: blocked,
// plus the running stretch since since, when that is not zero.
type pendingReset struct {
	code    uint64
	blocked time.Duration
	since   time.Time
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

// markLocked queues s for the owner's drain, at the back unless it is
// already queued.
func (c *connStaging) markLocked(s *SendStream) {
	if !s.st.queued {
		s.st.queued = true
		c.queue = append(c.queue, s)
	}
}

// pendingLocked reports whether s still has staged bytes, a staged FIN or a
// pending boundary (a pending reset always has one).
func (s *SendStream) pendingLocked() bool {
	return len(s.st.buf) != 0 || s.st.finRequested || s.st.hasBoundary
}

func (s *SendStream) stagedPending() bool {
	st := &s.conn.staging
	st.mu.Lock()
	defer st.mu.Unlock()
	return s.pendingLocked()
}

// discardStagedLocked drops s's staged bytes and FIN, releasing their room.
// Call it on the owner.
func (c *connStaging) discardStagedLocked(s *SendStream) {
	if !s.pendingLocked() {
		return
	}
	c.changed = true
	s.st.buf, s.st.finRequested = s.st.buf[:0], false
	s.st.boundary, s.st.hasBoundary, s.st.reset = 0, false, nil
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

// drainStaged runs on the owner: it commits queued streams' staged bytes in
// the order they were first marked, within budget. A stream that keeps
// something staged, cut short by its turn or blocked on credit or queue
// room, keeps its place, so freed credit reaches the streams that have
// waited longest first. It also keeps the clock of each pending reliable
// reset blocked on the peer's credit, and the connection's drain wake for the
// earliest of them to expire.
func (c *Conn) drainStaged(budget int) (used int, more, parked, changed bool) {
	// Create the streams claimed since the owner last did (local_open.go):
	// a claim's nudge runs this drain for that, with or without bytes
	// staged, and on an ended connection it fails them, so none is
	// retained. drainStream checks again for claims made during the drain.
	c.createClaimed()
	st := &c.staging
	st.changed = false
	defer func() { changed = st.changed }()
	if c.raw.Err() != nil {
		// The connection has ended: nothing staged can be sent. Release it
		// all and wake its writers, so a retained Conn holds no buffers.
		st.mu.Lock()
		st.ended = true
		for _, s := range st.queue {
			s.st.queued = false
			st.discardStagedLocked(s)
		}
		st.queue = nil
		st.mu.Unlock()
		c.raw.SetDrainWake(time.Time{})
		return 0, false, false, false
	}
	st.mu.Lock()
	work := st.queue
	st.queue = nil
	st.mu.Unlock()
	// kept is filtered in place: it never passes the stream being drained.
	kept := work[:0]
	var now time.Time // read only if a reset is pending
	var wake time.Time
	cut := false
	for i, s := range work {
		if used >= budget {
			kept = append(kept, work[i:]...)
			more, cut = true, true
			break
		}
		n, runnable, blocked := c.drainStream(s, min(drainStreamTurn, budget-used))
		used += n
		wake = earlier(wake, c.timeResetPending(s, &now, blocked))
		st.mu.Lock()
		// Unqueued only under the lock that finds nothing staged, so a write
		// racing this drain either sees it queued or queues it again.
		if s.pendingLocked() {
			kept = append(kept, s)
			if runnable {
				more = true
			} else {
				parked = true
			}
		} else {
			s.st.queued = false
		}
		st.mu.Unlock()
	}
	// The filter left finished streams in the array past kept: drop them, so
	// a finished stream isn't held until its slot is reused.
	clear(work[len(kept):])
	st.mu.Lock()
	// Streams marked during the drain were marked after every kept one.
	st.queue = append(kept, st.queue...)
	st.mu.Unlock()
	if cut {
		// Streams not reached keep the wake already set.
		c.raw.SetDrainWake(earlier(wake, c.raw.DrainWake()))
		return used, more, true, false
	}
	c.raw.SetDrainWake(wake)
	return used, more, parked, false
}

// earlier returns the earlier of two times, either of which may be zero
// (none).
func earlier(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

// timeResetPending runs s's pending-reset clock after a drain (docs/
// ASYNC_WRITES.md, "The reset-pending timeout"). The clock runs only while the
// prefix waits on the peer's flow-control credit, and pauses otherwise. Once it
// reaches ResetPendingTimeout the reset gives up the rest of the prefix and
// goes out with the committed offset as its reliable size. It returns when the
// clock will expire, or zero while it isn't running.
func (c *Conn) timeResetPending(s *SendStream, clock *time.Time, blocked bool) time.Time {
	st := &c.staging
	st.mu.Lock()
	r := s.st.reset
	st.mu.Unlock()
	if r == nil {
		return time.Time{}
	}
	if clock.IsZero() {
		*clock = time.Now()
	}
	now := *clock
	if !blocked || !c.raw.StreamCreditBlocked(s.id) {
		if !r.since.IsZero() {
			r.blocked += now.Sub(r.since)
			r.since = time.Time{}
		}
		return time.Time{}
	}
	if r.since.IsZero() {
		r.since = now
	}
	limit := c.raw.ResetPendingTimeout()
	if spent := r.blocked + now.Sub(r.since); spent < limit {
		return now.Add(limit - spent)
	}
	st.mu.Lock()
	st.discardStagedLocked(s)
	st.mu.Unlock()
	// The engine's boundary snapshots what is committed, the prefix kept.
	_ = c.raw.SetReliableBoundary(s.id)
	_ = c.raw.CancelWriteReliable(s.id, r.code)
	return time.Time{}
}

// drainStream commits up to limit of s's staged bytes, and its FIN once every
// byte is committed. It runs on the owner. A pending reliable boundary stops
// the commit exactly there: the engine's boundary is set (and a pending reset
// issued) before anything after it is committed. It reports the bytes
// committed and whether work remains that is runnable (limit reached) or
// blocked (credit or queue room). A stream whose sending has ended has its
// staging discarded.
func (c *Conn) drainStream(s *SendStream, limit int) (committed int, runnable, blocked bool) {
	st := &c.staging
	// A stream claimed since the owner last created claims, even during this
	// drain, may already have bytes staged (local_open.go). Its claim came
	// first, so creating the claims creates it.
	if !s.created() {
		c.createClaimed()
	}
	if s.released || s.rejected.Load() {
		st.mu.Lock()
		st.discardStagedLocked(s)
		st.mu.Unlock()
		return 0, false, false
	}
	for {
		st.mu.Lock()
		data, fin := s.st.buf, s.st.finRequested
		boundary, hasBoundary, reset := s.st.boundary, s.st.hasBoundary, s.st.reset
		// data is read outside the lock: a writer's growth must not return
		// its block to the pool until this drain is done with it.
		s.st.draining = true
		st.mu.Unlock()
		if hasBoundary && boundary == 0 {
			// Everything under the boundary is committed: set it before
			// anything after it is, then finish a reset waiting for it. The
			// engine call stays under the lock with the check and the clear,
			// so a SetReliableBoundary that has since advanced the boundary
			// over newly staged bytes is never cleared by this one.
			st.mu.Lock()
			s.endDrainLocked()
			if !s.st.hasBoundary || s.st.boundary != 0 {
				st.mu.Unlock()
				continue
			}
			err := c.raw.SetReliableBoundary(s.id)
			s.st.hasBoundary = false
			st.changed = true
			if reset != nil {
				s.st.reset = nil
				st.discardStagedLocked(s)
			}
			st.mu.Unlock()
			if err == nil && reset != nil {
				err = c.raw.CancelWriteReliable(s.id, reset.code)
			}
			if err != nil {
				st.mu.Lock()
				st.discardStagedLocked(s)
				st.mu.Unlock()
				return committed, false, false
			}
			continue
		}
		if len(data) == 0 && !fin {
			st.mu.Lock()
			s.endDrainLocked()
			st.mu.Unlock()
			return committed, false, false
		}
		end := min(len(data), limit-committed)
		if hasBoundary {
			end = min(end, boundary)
		}
		finNow := fin && !hasBoundary && end == len(data)
		if end == 0 && !finNow {
			st.mu.Lock()
			s.endDrainLocked()
			st.mu.Unlock()
			return committed, true, false // limit reached
		}
		done := 0
		var err error
		for done < end || (finNow && done == end && err == nil) {
			var n int
			n, err = c.raw.WriteStream(s.id, data[done:end], finNow)
			done += n
			if err != nil || (n == 0 && done < end) || done == end {
				break
			}
		}
		finDone := finNow && done == len(data) && err == nil
		blocked = errors.Is(err, engineStream.ErrWouldBlock)
		committed += done
		st.mu.Lock()
		s.endDrainLocked()
		if done > 0 {
			n := copy(s.st.buf, s.st.buf[done:])
			s.st.buf = s.st.buf[:n]
			if s.st.hasBoundary {
				s.st.boundary -= done
			}
		}
		if finDone {
			s.st.finRequested = false
		}
		if err != nil && !blocked {
			// Sending ended (reset, STOP_SENDING, rejection, a closed
			// connection): what's staged can never be sent.
			st.discardStagedLocked(s)
			st.mu.Unlock()
			return committed, false, false
		}
		if done > 0 {
			st.signalLocked(s)
		}
		if len(s.st.buf) == 0 {
			s.releaseStagingLocked() // An idle stream holds no buffer.
		}
		pending, atBoundary := s.pendingLocked(), s.st.hasBoundary && s.st.boundary == 0
		st.mu.Unlock()
		switch {
		case !pending:
			return committed, false, false
		case atBoundary:
			continue // apply the boundary, even past the limit: it commits nothing
		case blocked || done < end:
			return committed, false, true
		case committed >= limit:
			return committed, true, false
		}
	}
}

// writeStaged is Write for writes under largeWrite: it stages what fits,
// nudges the owner, and waits only for room.
func (s *SendStream) writeStaged(p []byte) (int, error) {
	if err := s.acquireGate(); err != nil {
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
	if !s.deadline.everSet.Load() {
		// Without a deadline, only a write that must wait for room needs an
		// operation context.
		n, _, err := s.stageSome(p)
		if total = n; err != nil || total == len(p) {
			return total, s.conn.connectionError(err)
		}
	}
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
			n, room, err := s.stageSome(p[total:])
			if total += n; err != nil || total == len(p) {
				return err
			}
			select {
			case <-room:
			case <-ctx.Done():
				return ctx.Err()
			case <-s.sendEnd.context().Done():
			case <-s.conn.ctx.Done():
			}
		}
	})
	return total, s.preferEnded(s.conn.connectionError(err))
}

// stageSome stages as much of p as there is room for. If that isn't all of it,
// room is closed when there is more. The caller holds the gate.
func (s *SendStream) stageSome(p []byte) (n int, room <-chan struct{}, err error) {
	st := &s.conn.staging
	st.mu.Lock()
	if st.ended {
		st.mu.Unlock()
		return 0, nil, s.connectionEnded()
	}
	if err := s.endedLocked(); err != nil {
		st.mu.Unlock()
		return 0, nil, err
	}
	if free := streamStagingCap - len(s.st.buf); free > 0 {
		n = min(free, len(p))
		s.reserveStagingLocked(n)
		s.st.buf = append(s.st.buf, p[:n]...)
		st.markLocked(s)
	}
	if n < len(p) {
		room = s.st.roomLocked()
	}
	st.mu.Unlock()
	// Nudge before waiting: a first write larger than the cap must tell the
	// owner there is something to drain.
	if n > 0 {
		s.conn.server.Nudge(s.conn.raw)
	}
	return n, room, nil
}

// acquireGate takes the gate, waiting until the write deadline if it is held.
// A free gate is taken even past the deadline (streamGate.acquire).
func (s *SendStream) acquireGate() error {
	if s.gate.tryAcquire() {
		return nil
	}
	return s.deadline.run(s.gate.acquire)
}

// closeStaged is Close: it requests FIN after staged
// bytes, marks the stream dirty even if nothing else is staged (the owner
// drains only dirty streams), and ends the send context at once.
func (s *SendStream) closeStaged() error {
	if err := s.acquireGate(); err != nil {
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
	if s.deadline.everSet.Load() {
		if err := s.deadline.run(func(ctx context.Context) error { return ctx.Err() }); err != nil {
			return s.preferEnded(s.conn.connectionError(err))
		}
	}
	st := &s.conn.staging
	st.mu.Lock()
	if st.ended {
		st.mu.Unlock()
		return s.connectionEnded()
	}
	if err := s.endedLocked(); err != nil {
		st.mu.Unlock()
		return err
	}
	// End sending before the lock goes, or a CancelWrite could discard the FIN
	// and end it first, after this Close had succeeded.
	if !s.sendEnd.endUnless(s.conn.raw.Failure, ErrStreamClosed) {
		st.mu.Unlock()
		return s.connectionEnded()
	}
	s.st.finRequested = true
	st.markLocked(s)
	st.mu.Unlock()
	s.conn.server.Nudge(s.conn.raw)
	s.closed = true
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

// endedLocked returns why sending ended, if it has, as seen under the staging
// lock: a caller that checked sendEnded earlier may since have lost a race
// with CancelWrite. What ended sending first comes before a pending reset,
// since CancelWrite can follow the end of the connection's context.
func (s *SendStream) endedLocked() error {
	if ended := s.sendEnded(); ended != nil {
		return ended
	}
	return s.pendingResetLocked()
}

// cancelledLocked is endedLocked with a pending reset before all else: a
// reset freezes the reliable boundary even after Close.
func (s *SendStream) cancelledLocked() error {
	if err := s.pendingResetLocked(); err != nil {
		return err
	}
	return s.sendEnded()
}

// pendingResetLocked is the error of a CancelWrite whose reset waits for the
// bytes before the reliable boundary.
func (s *SendStream) pendingResetLocked() error {
	if r := s.st.reset; r != nil {
		return &StreamError{StreamID: StreamID(s.id), ErrorCode: StreamErrorCode(r.code)}
	}
	return nil
}
