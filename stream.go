package quic

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"

	engineStream "github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/transport"
	"github.com/getlantern/photon/internal/wire"
)

type StreamID = transport.StreamID
type StreamErrorCode = transport.StreamErrorCode
type StreamError = transport.StreamError

// Err0RTTRejected means the peer rejected early data. The associated stream
// handle remains invalid even if a later stream reuses its numeric ID.
var Err0RTTRejected = transport.ErrEarlyDataRejected

// streamDeadline permits changing the deadline of an already blocked operation.
// One operation runs per direction, but senders waiting for their turn are
// bound by the same deadline, so every blocked caller shares the current
// generation's context, which set cancels.
//
// The context is reused by every operation of a generation, so an operation
// that completes without waiting allocates nothing: its channel and deadline
// timer are made only when something first waits on it (opContext.Done).
type streamDeadline struct {
	// everSet is set by the first set and never cleared: until then a read
	// needs no operation context (readUntimed).
	everSet    atomic.Bool
	mu         sync.Mutex
	at         time.Time
	generation uint64
	ctx        *opContext // the current generation's; nil until first used
}

func (d *streamDeadline) set(at time.Time) {
	d.everSet.Store(true)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.at = at
	d.generation++
	if d.ctx != nil {
		d.ctx.end(context.Canceled)
		d.ctx = nil
	}
}
func (d *streamDeadline) run(fn func(context.Context) error) error {
	for {
		d.mu.Lock()
		generation := d.generation
		if d.ctx == nil {
			d.ctx = &opContext{at: d.at}
		}
		ctx := d.ctx
		d.mu.Unlock()
		ctx.enter()
		err := fn(ctx)
		ctx.leave()
		d.mu.Lock()
		changed := generation != d.generation
		d.mu.Unlock()
		// Only an uncommitted operation may be retried. Runtime.Wait returns the
		// actual callback result if cancellation races a committed operation.
		if changed && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			continue
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return os.ErrDeadlineExceeded
		}
		return err
	}
}

// opContext is a stream direction's operation context for one deadline
// generation: it ends at the deadline, or with context.Canceled when the
// deadline changes. Its channel and timer are made lazily, on the first Done.
type opContext struct {
	at     time.Time
	mu     sync.Mutex
	done   chan struct{}
	err    error
	timer  *time.Timer
	active int // operations in progress; the timer runs only while one is
}

// enter and leave bracket an operation. When the last one leaves, the timer
// stops, so a far deadline on an idle stream holds nothing; Done re-arms it.
func (c *opContext) enter() { c.mu.Lock(); c.active++; c.mu.Unlock() }
func (c *opContext) leave() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active--; c.active == 0 && c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
}

func (c *opContext) Deadline() (time.Time, bool) { return c.at, !c.at.IsZero() }
func (c *opContext) Value(any) any               { return nil }

func (c *opContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil && !c.at.IsZero() && !time.Now().Before(c.at) {
		c.endLocked(context.DeadlineExceeded)
	}
	return c.err
}

func (c *opContext) Done() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.done == nil {
		c.done = make(chan struct{})
		if c.err != nil {
			close(c.done)
		}
	}
	// Armed while something can wait on it; leave stops it once idle.
	if c.err == nil && !c.at.IsZero() && c.timer == nil {
		if wait := time.Until(c.at); wait <= 0 {
			c.endLocked(context.DeadlineExceeded)
		} else {
			c.timer = time.AfterFunc(wait, func() { c.end(context.DeadlineExceeded) })
		}
	}
	return c.done
}

func (c *opContext) end(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endLocked(err)
}

func (c *opContext) endLocked(err error) {
	if c.err != nil {
		return
	}
	c.err = err
	if c.done != nil {
		close(c.done)
	}
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
}

type streamHandle struct {
	rejected       atomic.Bool
	conn           *Conn
	id             uint64
	released       bool            // owner goroutine only
	readTerminal   error           // owner goroutine only
	receiveContext context.Context // immutable after construction
	sendContext    context.Context // immutable after construction
	cancelSend     context.CancelCauseFunc
	cancelReceive  context.CancelCauseFunc
	sendTerminal   error  // owner goroutine only
	sendAbandoned  error  // owner goroutine only
	finalSize      uint64 // owner / stoppedReadsMu only
	finalKnown     bool
	finalCallback  func(int64)
	// recv is the stream's receive state, which the application reads
	// directly (docs/WAKEUPS.md, phase B); nil for a send-only stream.
	// Immutable after construction; a stream opened without the owner gets
	// it when claimed, and the engine adopts it (local_open.go).
	recv *engineStream.Receive
	// claimPending: opened without the owner, which hasn't created it yet.
	claimPending atomic.Bool
}

// markReleased runs on the connection owner before stream IDs can be reused.
// FIN may already have closed the send context normally, but that is not proof
// of delivery. Rejection must override the retained delivery result.
func (h *streamHandle) markReleased(terminal error) {
	h.released, h.readTerminal = true, terminal
	if errors.Is(terminal, Err0RTTRejected) {
		h.finalCallback = nil
		h.sendTerminal = terminal
		h.rejected.Store(true)
	}
}

func (h *streamHandle) markReleasedWithSendError(readErr, sendErr error) {
	h.markReleased(readErr)
	if h.rejected.Load() {
		return
	}
	// The engine releases a live stream only once its send side completes. After
	// connection failure it releases retained receive storage alone, which says
	// nothing about delivery: the send side ended with the connection.
	if h.sendContext != nil {
		h.sendAbandoned = context.Cause(h.conn.ctx)
		if sendErr == nil {
			sendErr = h.sendAbandoned
		}
	}
	if sendErr != nil {
		h.sendTerminal = sendErr
	}
}

func (h *streamHandle) StreamID() StreamID { return StreamID(h.id) }

// Release waits until received data has been consumed and all sent data or reset
// has been acknowledged, then relinquishes engine storage and stream credit.
// Cleanup is automatic; this optional method waits for it to finish. It does
// not wait for credit withheld by Config.RequireStreamCreditRelease.
// Finish or cancel both directions before calling Release.
func (h *streamHandle) Release(ctx context.Context) error {
	if h.rejected.Load() {
		return Err0RTTRejected
	}
	return h.conn.waitReceive(ctx, func() (bool, error) {
		if h.released {
			if h.rejected.Load() {
				return true, Err0RTTRejected
			}
			return true, h.sendAbandoned
		}
		err := h.conn.raw.ReleaseStream(h.id)
		return !errors.Is(err, engineStream.ErrWouldBlock), errUnlessBlocked(err)
	})
}
func errUnlessBlocked(err error) error {
	if errors.Is(err, engineStream.ErrWouldBlock) {
		return nil
	}
	return err
}

// ReceiveStream provides a serialized reader with independently mutable deadlines.
type ReceiveStream struct {
	*streamHandle
	mu       sync.Mutex
	deadline streamDeadline
}

func (s *ReceiveStream) Read(p []byte) (int, error) {
	return s.read(p, false)
}

// Peek fills p without consuming stream data or granting more receive credit.
// It waits for len(p) bytes or a terminal error and respects SetReadDeadline.
// A short terminal prefix is returned with EOF or the stream cancellation error.
func (s *ReceiveStream) Peek(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return s.read(p, true)
}

// read reads or peeks the stream's receive state directly, without the
// connection owner (docs/WAKEUPS.md, phase B). It waits, when nothing is
// ready, on the state's own signal, which the owner gives when it adds data
// or a terminal state, and which a deadline set meanwhile or the end of the
// connection's context also gives (readUntimed). Consumption that owes the
// peer credit, and the read that first finds the stream drained, are
// reported to the owner.
func (s *ReceiveStream) read(p []byte, peek bool) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rejected.Load() {
		return 0, Err0RTTRejected
	}
	if len(p) == 0 {
		return 0, nil
	}
	if !s.deadline.everSet.Load() {
		if n, err, done := s.readUntimed(p, peek); done {
			return n, err
		}
	}
	var n int
	err := s.deadline.run(func(ctx context.Context) error {
		// An expired deadline fails the read before anything is read, as it
		// fails a write before anything is staged.
		if err := ctx.Err(); err != nil {
			return err
		}
		terminal := s.receiveContext.Done()
		for {
			// Every attempt, retries included, honours an expired deadline
			// first: a read past it leaves buffered data alone.
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			var wait <-chan struct{}
			n, wait, err = s.readOnce(p, peek)
			if !errors.Is(err, engineStream.ErrWouldBlock) {
				return s.readError(err)
			}
			select {
			case <-wait:
			case <-ctx.Done():
				return ctx.Err()
			case <-terminal:
				// Rejection and the connection's end both end the receive
				// context; a reset or FIN does too, but those also wake wait,
				// and may still leave data to read: look once more.
				if s.rejected.Load() {
					return Err0RTTRejected
				}
				terminal = nil
			case <-s.conn.ctx.Done():
				if err := ctx.Err(); err != nil {
					return err
				}
				if n, _, err = s.readOnce(p, peek); !errors.Is(err, engineStream.ErrWouldBlock) {
					return s.readError(err)
				}
				return s.conn.connectionError(transport.ErrEndpointClosed)
			}
		}
	})
	return n, err
}
func (s *ReceiveStream) SetReadDeadline(t time.Time) error {
	s.deadline.set(t)
	// A read waiting without a deadline (readUntimed) waits on its stream
	// alone: wake it to take the deadline's path.
	s.recv.Wake()
	return nil
}
func (s *ReceiveStream) CancelRead(code StreamErrorCode) {
	_ = s.conn.waitReceive(context.Background(), func() (bool, error) {
		if s.released {
			return true, nil
		}
		return true, s.conn.raw.CancelRead(s.id, uint64(code))
	})
}

// ReleaseStreamCredit allows the peer to open a new stream in place of this one.
// It only has an effect if Config.RequireStreamCreditRelease is set. The peer
// receives the credit once the stream's storage has been reclaimed (see Release)
// and ReleaseStreamCredit has been called, in either order. Repeated calls do
// nothing.
func (s *ReceiveStream) ReleaseStreamCredit() {
	if s.rejected.Load() {
		return
	}
	_ = s.conn.server.DoConn(context.Background(), s.conn.raw, func(*transport.ServerEndpoint) error {
		return s.conn.raw.ReleaseStreamCredit(s.id)
	})
}

// SendStream serializes writes, retaining byte order across blocked flow control.
// Close queues FIN after previous writes; it does not close the receive side.
type SendStream struct {
	*streamHandle
	gate     streamGate
	deadline streamDeadline
	closed   bool
	st       streamStaging // guarded by conn.staging.mu
}

// streamGate is a mutex whose waiters can give up: a blocked Write holds it
// indefinitely, and WaitAcknowledged holds it under an unrelated context.
type streamGate chan struct{}

func (g streamGate) tryAcquire() bool {
	select {
	case g <- struct{}{}:
		return true
	default:
		return false
	}
}

// acquire prefers an uncontended gate over a finished context, so expiry
// alone never preempts the stream's own terminal errors.
func (g streamGate) acquire(ctx context.Context) error {
	if g.tryAcquire() {
		return nil
	}
	select {
	case g <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (g streamGate) release() { <-g }

func newSendStream(h *streamHandle) *SendStream {
	return &SendStream{streamHandle: h, gate: make(streamGate, 1)}
}

// Write stages p and returns once the stream owns it, without waiting for the
// connection to send it (docs/ASYNC_WRITES.md). It blocks only while the
// stream's staging (64 KiB) is full. A write of 32 KiB or more, which fills
// packets on its own, is committed directly instead, as before, and can wait
// for the peer's credit. An error that ends sending after Write returned is
// reported by the next Write or Close, or after Close by WaitAcknowledged,
// which is how to learn the peer has the bytes.
func (s *SendStream) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, s.sendEnded()
	}
	// A large write already fills whole packets, so staging would only add a
	// copy: commit it directly, behind anything staged, as before.
	if len(p) >= largeWrite {
		return s.WriteWithLimit(p, nil)
	}
	return s.writeStaged(p)
}

// TryWriteAll queues all of p or returns ErrWouldBlock without queuing any of it,
// unless sending has ended, which it reports instead of ErrWouldBlock.
// It does not wait for QUIC credit, queue capacity or another writer, and ignores
// the write deadline. It can wait briefly for the connection owner to run.
func (s *SendStream) TryWriteAll(p []byte) error {
	// Nothing to queue: report only why sending ended, as an empty Write does,
	// without contending for the gate.
	if len(p) == 0 {
		return s.sendEnded()
	}
	if !s.gate.tryAcquire() {
		// A busy gate is worth retrying only while sending can still happen.
		if ended := s.sendEnded(); ended != nil {
			return ended
		}
		return ErrWouldBlock
	}
	defer s.gate.release()
	if s.rejected.Load() {
		return Err0RTTRejected
	}
	if s.closed {
		return ErrStreamClosed
	}
	err := s.conn.server.DoConn(context.Background(), s.conn.raw, func(*transport.ServerEndpoint) error {
		// Sending already ended (a CancelWrite, perhaps still waiting for its
		// prefix): report it as Write does, before the engine's own view,
		// which a later STOP_SENDING can replace.
		if ended := s.sendEnded(); ended != nil {
			return ended
		}
		if s.released {
			if s.sendTerminal != nil && s.sendTerminal != context.Canceled {
				return s.sendTerminal
			}
			return ErrStreamClosed
		}
		// Staged bytes go first, or p would overtake them.
		s.conn.drainStream(s, streamStagingCap)
		if s.stagedPending() {
			return engineStream.ErrWouldBlock
		}
		return s.conn.raw.TryWriteStreamAll(s.id, p)
	})
	if errors.Is(err, engineStream.ErrWouldBlock) {
		return ErrWouldBlock
	}
	return s.conn.connectionError(err)
}

// maxWriteTurn bounds the bytes one owner turn commits for a direct write.
const maxWriteTurn = 256 << 10

// WriteWithLimit applies external credit to each new STREAM frame after QUIC
// flow control. The limiter receives a positive maximum and its result is
// clamped to [0, maximum]. A reduced allowance returns the committed prefix and
// ErrWriteLimitReached. Retransmissions never invoke the limiter again.
// The callback runs on the connection owner: it must be concurrency-safe,
// must not block, and must not call QUIC methods. A nil limiter behaves as Write.
//
// Past the write deadline a write returns os.ErrDeadlineExceeded, unless
// sending has already ended (CancelWrite, the peer's STOP_SENDING, rejected
// early data or the connection closing): then it returns that cause, which no
// retry can get past. An empty write sends nothing and waits for nothing, not
// even earlier writes or a pending Close, so it ignores the deadline and
// reports only why sending ended, if it has.
func (s *SendStream) WriteWithLimit(p []byte, limiter func(int) int) (int, error) {
	if len(p) == 0 {
		return 0, s.sendEnded()
	}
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
	// Keep one deadline context across partial commits. If the deadline changes,
	// run resumes at total, preserving bytes already accepted by the owner.
	err := s.deadline.run(func(ctx context.Context) error {
		for total < len(p) {
			var n int
			// A plain large write copies this turn's bytes into frame-sized
			// chunks here, on the writer's goroutine, and the owner commits
			// each as a frame's own storage (transport's write_chunks.go):
			// the copy leaves the owner, which bounds Bulk with the
			// receiving one.
			var chunks [][]byte
			var pool chan []byte
			used, chunked := 0, 0
			if hint := s.conn.raw.WriteChunkHint(); limiter == nil && hint > 0 && len(p)-total >= largeWrite {
				pool = s.conn.raw.ChunkPool()
				limit := min(len(p)-total, maxWriteTurn)
				for off := 0; off < limit; off += hint {
					chunk := transport.NewChunk(pool)
					chunks = append(chunks, append(chunk, p[total+off:total+min(off+hint, limit)]...))
				}
			}
			err := s.conn.server.WaitConn(ctx, s.conn.raw, func(*transport.ServerEndpoint) (bool, error) {
				var err error
				// As in TryWriteAll: the caller's own ending first.
				if ended := s.sendEnded(); ended != nil {
					return true, ended
				}
				if s.released {
					if s.sendTerminal != nil && s.sendTerminal != context.Canceled {
						return true, s.sendTerminal
					}
					return true, ErrStreamClosed
				}
				// Staged bytes go first, or p would overtake them; with some
				// still staged, wait for the owner to drain them.
				if n == 0 {
					s.conn.drainStream(s, drainStreamTurn)
					if s.stagedPending() {
						return false, nil
					}
				}
				// Bound each owner turn so packet processing, cancellation and
				// other streams can run between batches. Report any committed
				// bytes as progress even when the next fragment would block.
				// Each turn costs the writer and the owner a goroutine switch
				// apiece, so the bound is large: at 32 KiB, a 64 KiB write took
				// two turns, and the switches were most of photon's extra
				// scheduling cost against quic-go.
				limit := min(len(p)-total, maxWriteTurn)
				for chunks != nil && used < len(chunks) {
					wrote, u, err := s.conn.raw.WriteStreamChunks(s.id, chunks[used:], nil)
					n += wrote
					for _, chunk := range chunks[used : used+u] {
						chunked += len(chunk)
					}
					used += u
					if errors.Is(err, engineStream.ErrWouldBlock) {
						return n > 0, nil
					}
					if err != nil {
						return true, err
					}
					// Nothing, or a chunk in part: the next turn chunks again
					// from what was committed.
					if wrote == 0 || n < chunked {
						return n > 0, nil
					}
				}
				for chunks == nil && n < limit {
					var wrote int
					wrote, err = s.conn.raw.WriteStreamWithLimit(s.id, p[total+n:total+limit], limiter)
					n += wrote
					if errors.Is(err, engineStream.ErrWouldBlock) {
						return n > 0, nil
					}
					if err != nil {
						return true, err
					}
					if wrote == 0 {
						return n > 0, nil
					}
				}
				return true, nil
			})
			total += n
			// Chunks no frame took go back for the next turn.
			for _, chunk := range chunks[used:] {
				select {
				case pool <- chunk:
				default:
				}
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	return total, s.preferEnded(s.conn.connectionError(err))
}

// sendEnded reports why the send direction has ended, or nil while it has
// not. It reads the send context, which ends with the cause as sending does
// and with the connection, so it never waits for the connection owner.
func (s *SendStream) sendEnded() error {
	// Rejection overrides a send context that had already ended with FIN.
	if s.rejected.Load() {
		return Err0RTTRejected
	}
	ctx := s.sendContext
	if ctx != nil && ctx.Err() != nil {
		// Sending that already ended (FIN, a reset) keeps its cause.
		return s.conn.connectionError(context.Cause(ctx))
	}
	// Otherwise the connection's failure ends sending at once, before the
	// contexts derived from it do: a reader it has already failed may write
	// next.
	if err := s.conn.raw.Failure(); err != nil {
		return s.conn.connectionError(err)
	}
	return nil
}

// preferEnded replaces an expired write deadline with the reason sending
// ended, when it has: a reset or a closed connection is not a timeout, and a
// caller must not be told the call may be retried. Write and Close past their
// deadline report it this way.
func (s *SendStream) preferEnded(err error) error {
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		return err
	}
	if ended := s.sendEnded(); ended != nil {
		return ended
	}
	return err
}

// Close queues FIN after earlier writes; it does not close the receive side.
// Repeating it after it succeeded returns nil, unless the server has since
// rejected early data (Err0RTTRejected). Past the write deadline it
// reports, as a write does, why sending ended if it has.
func (s *SendStream) Close() error { return s.closeStaged() }

// WaitAcknowledged waits for delivery of all previously committed bytes and FIN
// (if closed), without closing the stream. It serializes with Write and Close;
// use its context to bound the wait. Write deadlines do not control this wait.
// A reset or connection failure is returned rather than treated as delivery.
func (s *SendStream) WaitAcknowledged(ctx context.Context) error {
	if err := s.gate.acquire(ctx); err != nil {
		return s.preferAbnormalEnd(err)
	}
	defer s.gate.release()
	if s.rejected.Load() {
		return Err0RTTRejected
	}
	err := s.conn.server.WaitConn(ctx, s.conn.raw, func(*transport.ServerEndpoint) (bool, error) {
		if s.released {
			if s.sendTerminal != nil && s.sendTerminal != context.Canceled {
				return true, s.sendTerminal
			}
			return true, nil
		}
		// A terminal error comes first: once the connection or the stream's
		// sending has ended, staged bytes will never be committed.
		err := s.conn.raw.StreamAcknowledged(s.id)
		if err != nil && !errors.Is(err, engineStream.ErrWouldBlock) {
			return true, err
		}
		// Staged bytes and a staged FIN aren't committed yet, so the engine's
		// check alone could report them delivered.
		if s.stagedPending() {
			return false, nil
		}
		return !errors.Is(err, engineStream.ErrWouldBlock), errUnlessBlocked(err)
	})
	return s.preferAbnormalEnd(s.conn.connectionError(err))
}

// preferAbnormalEnd replaces the end of a wait's own context with a reset,
// rejected early data or a closed connection, when sending ended that way:
// those are delivery results, not a reason to wait again. Sending that ended
// normally with FIN says nothing about delivery, so the context's error stands:
// a connection lost after that FIN may or may not have been told of its
// delivery, which only the wait itself, holding the gate, can establish.
// Without a FIN, a connection lost while the wait could not hold the gate is
// reported as a failure even if its bytes had been acknowledged first.
func (s *SendStream) preferAbnormalEnd(err error) error {
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if ended := s.sendEnded(); ended != nil && !errors.Is(ended, ErrStreamClosed) {
		return ended
	}
	return err
}

func (s *SendStream) SetWriteDeadline(t time.Time) error { s.deadline.set(t); return nil }

// SetPriority sets scheduling urgency, clipped to 0–7 (zero is highest).
// Incremental streams share turns; non-incremental streams use ascending IDs.
// The default is urgency 3 and incremental true. Retransmissions precede new
// stream data. Changes affect queued and future data, not sealed packets.
func (s *SendStream) SetPriority(urgency int8, incremental bool) {
	_ = s.conn.server.DoConn(context.Background(), s.conn.raw, func(*transport.ServerEndpoint) error {
		if !s.released && !s.rejected.Load() {
			s.conn.raw.SetStreamPriority(s.id, urgency, incremental)
		}
		return nil
	})
}

// SetReliableBoundary marks every byte written so far for reliable delivery
// if a later CancelWrite uses partial reset (RESET_STREAM_AT). Repeated calls
// advance the boundary, also after Close; CancelWrite freezes it. It has no
// effect when the peer does not support partial stream reset. It returns
// without waiting for the connection: bytes still staged under the boundary
// are committed before anything written after it.
func (s *SendStream) SetReliableBoundary() {
	if boundaryRefused(s.sendEnded()) {
		return
	}
	st := &s.conn.staging
	st.mu.Lock()
	// A call racing CancelWrite can pass the check above but not this one.
	if st.ended || boundaryRefused(s.cancelledLocked()) {
		st.mu.Unlock()
		return
	}
	s.st.boundary, s.st.hasBoundary = len(s.st.buf), true
	st.markLocked(s)
	st.mu.Unlock()
	s.conn.server.Nudge(s.conn.raw)
}

// boundaryRefused reports whether sending ended in a way that freezes the
// reliable boundary. The stream's own Close doesn't: until the stream
// completes, a boundary set after it still protects the bytes before it from
// a later CancelWrite, as quic-go allows.
func boundaryRefused(ended error) bool {
	return ended != nil && !errors.Is(ended, ErrStreamClosed)
}

// CancelWrite abandons sending with code. It returns at once and later writes
// fail. Without a reliable boundary, or with a peer that doesn't support
// partial reset, staged bytes are discarded and RESET_STREAM goes out. With a
// boundary over bytes still staged, only the bytes past it are discarded: the
// connection commits the rest as the peer's credit allows, then sends
// RESET_STREAM_AT protecting them. If the peer withholds that credit for three
// PTOs in all, the reset protects only what was committed by then; the
// peer's STOP_SENDING meanwhile abandons the prefix (docs/ASYNC_WRITES.md).
// A code QUIC can't carry (above 2^62-1) cancels nothing.
func (s *SendStream) CancelWrite(code StreamErrorCode) {
	// The engine would reject it only after staging was cut and sending
	// ended, leaving the peer with neither a reset nor a FIN.
	if uint64(code) > wire.MaxVarint {
		return
	}
	_ = s.conn.server.DoConn(context.Background(), s.conn.raw, func(*transport.ServerEndpoint) error {
		return s.cancelWriteOnOwner(code)
	})
}

// cancelWriteOnOwner is CancelWrite's work, on the owner, for a code already
// checked.
func (s *SendStream) cancelWriteOnOwner(code StreamErrorCode) error {
	st := &s.conn.staging
	st.mu.Lock()
	if s.st.reset != nil {
		st.mu.Unlock()
		return nil // the first cancellation stands
	}
	if s.released {
		st.discardStagedLocked(s)
		st.mu.Unlock()
		return nil
	}
	partial := s.st.hasBoundary && s.conn.raw.PartialResetAllowed() && s.conn.raw.SendError(s.id) == nil
	if !partial || s.st.boundary == 0 {
		// Nothing protected is staged: the boundary, if any, covers only
		// committed bytes. Set it before resetting, since the owner may not
		// have yet, even when sending has ended: after Close the FIN can be
		// committed and unacknowledged, and a boundary set then still
		// protects the bytes before it. (The engine ignores it for a peer
		// without partial reset, or a stream already reset or complete.)
		atBoundary := s.st.hasBoundary && s.st.boundary == 0
		st.discardStagedLocked(s)
		// End sending before the lock goes: a writer the discard woke
		// must not stage, or a Close request FIN, before the engine's
		// reset ends it. The engine ends it with this same error.
		s.endSendLocked(code)
		st.mu.Unlock()
		if atBoundary {
			if err := s.conn.raw.SetReliableBoundary(s.id); err != nil {
				return err
			}
		}
		return s.conn.raw.CancelWriteReliable(s.id, uint64(code))
	}
	s.st.buf = s.st.buf[:s.st.boundary]
	s.st.finRequested = false
	s.st.reset = &pendingReset{code: uint64(code)}
	st.markLocked(s)
	st.signalLocked(s)
	s.endSendLocked(code)
	st.mu.Unlock()
	s.conn.server.Nudge(s.conn.raw)
	return nil
}

// Stream is a bidirectional stream. One reader and one writer can progress
// concurrently. Engine storage and peer credit are reclaimed automatically once
// received data is consumed and sent data or reset is acknowledged; with
// Config.RequireStreamCreditRelease the credit also waits for ReleaseStreamCredit.
type Stream struct {
	*ReceiveStream
	*SendStream
}

func (s *Stream) StreamID() StreamID { return s.ReceiveStream.StreamID() }

// ReleaseStreamCredit behaves as ReceiveStream.ReleaseStreamCredit, once both
// directions have completed. For streams opened locally it does nothing.
func (s *Stream) ReleaseStreamCredit()              { s.ReceiveStream.ReleaseStreamCredit() }
func (s *Stream) Release(ctx context.Context) error { return s.ReceiveStream.Release(ctx) }
func (s *Stream) SetDeadline(t time.Time) error {
	s.ReceiveStream.SetReadDeadline(t)
	return s.SendStream.SetWriteDeadline(t)
}
func newStream(h *streamHandle) *Stream {
	return &Stream{ReceiveStream: &ReceiveStream{streamHandle: h}, SendStream: newSendStream(h)}
}

func (c *Conn) stream(ctx context.Context, uni, accept, wait bool) (*streamHandle, error) {
	var id uint64
	var handle *streamHandle
	operation := func(*transport.ServerEndpoint) (bool, error) {
		if c.raw.EarlyDataRejected() && !c.earlyStreamsRecovered {
			return true, Err0RTTRejected
		}
		var err error
		if accept {
			id, err = c.raw.AcceptStream(uni)
		} else {
			// Claimed streams take the IDs before this one; the count of
			// opens stays shared with them (local_open.go).
			o := &c.opens[directionIndex(uni)]
			o.mu.Lock()
			c.createClaimedLocked(o, uni)
			if id, err = c.raw.OpenStream(uni); err == nil {
				o.opened++
			}
			o.mu.Unlock()
		}
		if wait && errors.Is(err, engineStream.ErrWouldBlock) {
			return false, nil
		}
		if !accept && !wait && errors.Is(err, engineStream.ErrWouldBlock) {
			return true, &StreamLimitReachedError{}
		}
		if err == nil {
			receive, send := !uni || accept, !uni || !accept
			handle = c.newStreamHandle(id, receive, send)
			if err = c.attachStream(handle, receive, send); err != nil {
				if handle.cancelSend != nil {
					handle.cancelSend(err)
				}
				if handle.cancelReceive != nil {
					handle.cancelReceive(err)
				}
			}
		}
		return true, err
	}
	if !accept {
		if wait && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if h := c.claimOpen(uni); h != nil {
			return h, nil
		}
		if wait {
			defer c.parkOpen(uni)()
		}
	}
	var err error
	if wait {
		err = c.server.WaitConn(ctx, c.raw, operation)
	} else {
		err = c.server.DoConn(ctx, c.raw, func(e *transport.ServerEndpoint) error { _, err := operation(e); return err })
	}
	if err != nil {
		return nil, c.connectionError(err)
	}
	return handle, nil
}
func (c *Conn) AcceptStream(ctx context.Context) (*Stream, error) {
	h, err := c.takeAccepted(ctx, false)
	if err != nil {
		return nil, err
	}
	return newStream(h), nil
}
func (c *Conn) OpenStream() (*Stream, error) {
	h, err := c.stream(context.Background(), false, false, false)
	if err != nil {
		return nil, err
	}
	return newStream(h), nil
}
func (c *Conn) OpenStreamSync(ctx context.Context) (*Stream, error) {
	h, err := c.stream(ctx, false, false, true)
	if err != nil {
		return nil, err
	}
	return newStream(h), nil
}
func (c *Conn) AcceptUniStream(ctx context.Context) (*ReceiveStream, error) {
	h, err := c.takeAccepted(ctx, true)
	if err != nil {
		return nil, err
	}
	return &ReceiveStream{streamHandle: h}, nil
}
func (c *Conn) OpenUniStream() (*SendStream, error) {
	h, err := c.stream(context.Background(), true, false, false)
	if err != nil {
		return nil, err
	}
	return newSendStream(h), nil
}
func (c *Conn) OpenUniStreamSync(ctx context.Context) (*SendStream, error) {
	h, err := c.stream(ctx, true, false, true)
	if err != nil {
		return nil, err
	}
	return newSendStream(h), nil
}

// Context is canceled when Close queues FIN, CancelWrite resets the stream,
// the peer stops receiving, or the connection terminates. Normal Close uses
// ErrStreamClosed as its cause. This does not wait for delivery or peer EOF.
func (s *SendStream) Context() context.Context { return s.sendContext }

// Completed receive storage outlives the socket owner. Ownership transfers only
// after Done closes, which joins all endpoint cleanup. Serialize all such reads,
// cancellation and release callbacks across streams on the same connection.
func (c *Conn) waitReceive(ctx context.Context, run func() (bool, error)) error {
	err := c.server.WaitConn(ctx, c.raw, func(*transport.ServerEndpoint) (bool, error) { return run() })
	if !errors.Is(err, transport.ErrEndpointClosed) {
		return err
	}
	select {
	case <-c.server.Done():
	case <-ctx.Done():
		return ctx.Err()
	}
	c.stoppedReadsMu.Lock()
	defer c.stoppedReadsMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	ready, err := run()
	if !ready && err == nil {
		return transport.ErrEndpointClosed
	}
	return err
}

// ReceiveContext is canceled when all bytes through FIN arrive, the peer resets
// the stream, CancelRead is called, or the connection terminates. Normal FIN uses
// io.EOF as its cause. Buffered stream data remains readable after FIN completion;
// this context does not indicate that the application has consumed it.
func (s *ReceiveStream) ReceiveContext() context.Context { return s.receiveContext }

// endSendLocked ends the send context with CancelWrite's error, under the
// staging lock, so writers that take the lock next see it. A context that
// has already ended keeps its cause.
func (s *SendStream) endSendLocked(code StreamErrorCode) {
	if s.cancelSend != nil {
		s.cancelSend(&StreamError{StreamID: StreamID(s.id), ErrorCode: code})
	}
}

// readUntimed is read on a stream that has never had a deadline: no
// operation context, and one channel to wait on, which every way a read can
// progress or end closes: data, FIN, reset, cancellation, the connection's
// failure or stop (Receive.End, Receive.Stop), and the end of the
// connection's context, which can come from the application's ConnContext
// with the connection still open (Conn.waitRead). It gives up, done false,
// once a deadline is set, which wakes it (SetReadDeadline). The wait channel
// comes from readOnce, made under the receive lock, before the flag is
// checked and before the read registers. A deadline set after the flag's
// check closes that channel. A context that ended before waitRead's check
// keeps the read from waiting at all; one that ends after it closes the
// channel (wakeWaitingReads).
func (s *ReceiveStream) readUntimed(p []byte, peek bool) (n int, err error, done bool) {
	for {
		var wait <-chan struct{}
		n, wait, err = s.readOnce(p, peek)
		if !errors.Is(err, engineStream.ErrWouldBlock) {
			return n, s.readError(err), true
		}
		if s.deadline.everSet.Load() {
			return 0, nil, false
		}
		if s.conn.waitRead(s) {
			<-wait
			s.conn.doneWaiting(s)
		}
		// A deadline set while this read waited, or while it registered,
		// may already have expired: the timed path checks it before reading
		// anything, so data arriving meanwhile stays buffered, as it would
		// there. Before the context's end too, which also reads.
		if s.deadline.everSet.Load() {
			return 0, nil, false
		}
		if s.rejected.Load() {
			return 0, Err0RTTRejected, true
		}
		if s.conn.ctx.Err() != nil {
			// As a read waiting on the connection's context did: what's
			// still readable first, then the connection's cause.
			if n, _, err = s.readOnce(p, peek); !errors.Is(err, engineStream.ErrWouldBlock) {
				return n, s.readError(err), true
			}
			return n, s.conn.connectionError(transport.ErrEndpointClosed), true
		}
	}
}

// waitRead registers s's untimed read as waiting, unless the connection's
// context has ended, in which case it returns false. The context's end wakes
// every registered read (wakeWaitingReads). The check and the registration
// share the lock the wake takes, so a read can't register after the wake
// has passed it by.
func (c *Conn) waitRead(s *ReceiveStream) bool {
	c.waitingMu.Lock()
	defer c.waitingMu.Unlock()
	if c.ctx.Err() != nil {
		return false
	}
	if c.waiting == nil {
		c.waiting = make(map[*ReceiveStream]struct{})
	}
	c.waiting[s] = struct{}{}
	return true
}

func (c *Conn) doneWaiting(s *ReceiveStream) {
	c.waitingMu.Lock()
	delete(c.waiting, s)
	c.waitingMu.Unlock()
}

// installReadWake makes the end of the connection's context wake its
// waiting untimed reads, which wait on their streams alone: the context can
// end without any stream learning of it (an application's ConnContext).
// Every Conn needs it, so both constructors call it (dial.go, listener.go).
func (c *Conn) installReadWake() { context.AfterFunc(c.ctx, c.wakeWaitingReads) }

// wakeWaitingReads runs once the connection's context ends.
func (c *Conn) wakeWaitingReads() {
	c.waitingMu.Lock()
	defer c.waitingMu.Unlock()
	for s := range c.waiting {
		s.recv.Wake()
	}
}

// readError is a read's error as the application sees it. A connection that
// stopped without failing (Receive.Stop) reports through the connection, as a
// read waiting on the connection's end did.
func (s *ReceiveStream) readError(err error) error {
	if errors.Is(err, transport.ErrEndpointClosed) {
		return s.conn.connectionError(transport.ErrEndpointClosed)
	}
	return transport.ReceiveError(s.id, err)
}

// readOnce is one attempt of read: it reads or peeks the receive state and,
// when the read owes credit or found the stream drained, tells the owner.
func (s *ReceiveStream) readOnce(p []byte, peek bool) (int, <-chan struct{}, error) {
	n, err, wait, notify := s.recv.ReadWait(p, peek)
	if notify {
		if s.conn.raw.NoteRead(s.id) {
			s.conn.server.Nudge(s.conn.raw)
		} else {
			// The connection has left its owner, which will process no more
			// notes: complete the read here, serialized with the owner while
			// it runs and with other stopped reads after.
			id := s.id
			_ = s.conn.waitReceive(context.Background(), func() (bool, error) {
				s.conn.raw.CompleteRead(id)
				return true, nil
			})
		}
	}
	return n, wait, err
}

func (c *Conn) newStreamHandle(id uint64, receive, send bool) *streamHandle {
	h := &streamHandle{conn: c, id: id}
	if receive {
		h.receiveContext, h.cancelReceive = context.WithCancelCause(c.ctx)
	}
	if send {
		h.sendContext, h.cancelSend = context.WithCancelCause(c.ctx)
	}
	return h
}

// attachStream connects h to the engine's stream: its receive state, and the
// stream's events, which the handle receives itself (streamWatcher) rather
// than through a closure for each. Call it on the owner.
func (c *Conn) attachStream(h *streamHandle, receive, send bool) error {
	if receive && h.recv == nil {
		h.recv = c.raw.StreamReceive(h.id)
	}
	c.registerDrain()
	return c.raw.WatchStream(h.id, (*streamWatcher)(h), receive, send)
}

// streamWatcher is a streamHandle as the engine's transport.StreamWatcher:
// its methods run on the connection owner.
type streamWatcher streamHandle

func (w *streamWatcher) ReceiveClosed(err error) { w.cancelReceive(err) }

func (w *streamWatcher) ReceiveFinalSize(size uint64) {
	w.finalSize, w.finalKnown = size, true
	callback := w.finalCallback
	w.finalCallback = nil
	if callback != nil {
		callback(int64(size))
	}
}

func (w *streamWatcher) SendClosed(cause error) {
	w.sendTerminal = cause
	// The handle keeps the engine's normal-close marker; the public Context
	// reports the quic-go cause.
	if cause == context.Canceled {
		cause = ErrStreamClosed
	}
	w.cancelSend(cause)
}

func (w *streamWatcher) Released(readErr, sendErr error) {
	(*streamHandle)(w).markReleasedWithSendError(readErr, sendErr)
}
