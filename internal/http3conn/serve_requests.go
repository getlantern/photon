package http3conn

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	h3 "github.com/getlantern/photon/internal/http3wire"
	"github.com/getlantern/photon/internal/wire"
)

// RequestAcceptor must interrupt AcceptRequest when ctx is canceled, and fail
// only once ctx or the connection has ended: during a drain an accept error
// ends rejection of late streams, and the session reports the ending. The
// transport enforces stream identity and flow-control limits for requests not
// yet accepted.
type RequestAcceptor interface {
	AcceptRequest(context.Context) (ServerRequestStream, error)
}

func (t QUICTransport) AcceptRequest(ctx context.Context) (ServerRequestStream, error) {
	stream, err := t.Conn.AcceptStream(ctx)
	if err != nil {
		return nil, err
	}
	// HTTP/3 handles the stream, so the peer may replace it once it completes.
	stream.ReleaseStreamCredit()
	return stream, nil
}

// ServeRequestsConfig bounds all accepted tasks, including header/QPACK waits and
// error reporting. Request's Encoder, Decoder and Abort are assigned by Session.
// Report runs on the request goroutine and must return when ctx is canceled. It
// must not synchronously join the server. A nil Report discards request errors.
type ServeRequestsConfig struct {
	// Closing Drain stops admission, sends GOAWAY, and waits for acknowledged
	// responses before returning nil. Parent cancellation bounds the drain.
	Drain <-chan struct{}
	// IdleTimeout, if positive, closes the connection with H3_NO_ERROR once no
	// request stream has been active for that long; ServeRequests returns nil.
	IdleTimeout time.Duration
	// DrainGrace, if positive, bounds how long a drained connection waits for
	// its client to close before closing it with H3_NO_ERROR, so a client that
	// never does cannot hold it. Zero waits for the connection to end.
	DrainGrace time.Duration
	MaxActive  int
	Request    ServeRequestConfig
	Report     func(ctx context.Context, id uint64, err error)
	// Closing DrainCutoff ends a drained connection's wait for its client at
	// once, as the grace does, whether it is waiting already or later.
	DrainCutoff <-chan struct{}

	drainedHook func() // tests: GOAWAY acknowledged and every request done
}

// ServeRequests runs the server session's sole request accept loop. It applies
// backpressure before accepting another stream, so blocked requests cannot spawn
// unbounded goroutines. Request-scoped failures leave other requests running.
// On termination it cancels the session, closes the connection, interrupts shared
// QPACK writes and joins every accepted task. The owner must subsequently Stop
// the session to join its critical-stream tasks. Drain is graceful; cancellation
// is abortive. A peer-initiated close remains a transport error (including a
// normal application close) rather than proving acknowledgment of queued data,
// except after a drain's GOAWAY: then the connection ending completes the
// drain, and ServeRequests returns nil, unless a request running in the drain
// failed or a local protocol error ended it.
// This loop exclusively owns server GOAWAY and its cutoff while
// running; callers must not concurrently call SendGoaway.
func (s *Session) ServeRequests(parent context.Context, acceptor RequestAcceptor, config ServeRequestsConfig) (result error) {
	if parent == nil || acceptor == nil || !s.server || config.MaxActive < 1 || config.Request.Handler == nil || config.Request.MaxEncodedHeaders == 0 || config.Request.MaxEncodedHeaders > uint64(^uint(0)>>1) {
		return fmt.Errorf("http3: invalid server request loop configuration")
	}
	control, canDrain := s.control.(interface{ WaitAcknowledged(context.Context) error })
	if config.Drain != nil && !canDrain {
		return fmt.Errorf("http3: graceful drain requires control delivery barrier")
	}
	s.requestsMu.Lock()
	if s.servingRequests {
		s.requestsMu.Unlock()
		return fmt.Errorf("http3: request loop already started")
	}
	s.servingRequests = true
	s.requestsMu.Unlock()
	ctx, cancel := context.WithCancelCause(s.ctx)
	cancel = ancestorCauseFirst(cancel, parent, s.ctx)
	interrupted := make(chan struct{})
	stop := context.AfterFunc(parent, func() { defer close(interrupted); cancel(context.Cause(parent)); s.cancel(context.Cause(parent)) })
	if parent.Err() != nil {
		cancel(context.Cause(parent))
		s.cancel(context.Cause(parent))
	}
	var tasks sync.WaitGroup
	// releases waits on rejected streams' Release, joined once the connection
	// is closed, so a peer slow to end a rejected stream holds nothing up.
	var releases sync.WaitGroup
	var draining atomic.Bool // set before GOAWAY: the client may close once it arrives
	var failedMu sync.Mutex
	var failedInDrain error // the first failure of a request running in the drain
	var abortOnce sync.Once
	abort := func(code uint64, reason string) { abortOnce.Do(func() { s.transport.Abort(code, reason) }) }
	drained := false // a graceful drain completed; how the connection then ended does not matter
	// The connection ended after GOAWAY; the outcome is decided once every
	// request has returned, after the connection is closed.
	endedInDrain := false
	defer func() {
		if ctx.Err() != nil && !drained {
			result = context.Cause(ctx)
		}
		cancel(result)
		s.cancel(result) // interrupts critical writers before waiting for request cleanup
		code := uint64(0x100)
		var protocol *h3.Error
		if errors.As(result, &protocol) {
			code = protocol.Code
		}
		abort(code, "HTTP3 request loop stopped")
		if !stop() {
			<-interrupted
		}
		tasks.Wait()
		releases.Wait()
		if endedInDrain {
			failedMu.Lock()
			result = drainOutcome(result, failedInDrain)
			failedMu.Unlock()
		}
	}()
	acceptCtx, stopAccept := context.WithCancel(ctx)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-config.Drain:
			stopAccept()
		case <-acceptCtx.Done():
		}
	}()
	defer func() { stopAccept(); <-watchDone }()
	// Observe an already-closed drain synchronously, before waiting for settings.
	select {
	case <-config.Drain:
		stopAccept()
	default:
	}
	var idle *idleTimer
	if config.IdleTimeout > 0 {
		idle = newIdleTimer(config.IdleTimeout, stopAccept)
		defer idle.timer.Stop()
	}
	nextID := uint64(0)
	// releaseLater waits for a rejected stream off the loop. Its Release
	// fails only once the connection or ctx has ended, which the session
	// reports itself, so the error is not needed.
	releaseLater := func(stream ServerRequestStream) {
		releases.Add(1)
		go func() {
			defer releases.Done()
			_ = stream.Release(ctx)
		}()
	}
	drain := func() error {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if idle.hasExpired() {
			abort(0x100, "idle timeout")
			return nil
		}
		draining.Store(true)
		if err := s.SendGoaway(nextID); err != nil {
			return err
		}
		// A request stream the client opened before it saw GOAWAY would
		// otherwise wait, unanswered, until the connection closes. Reject it
		// so the client can retry it elsewhere (RFC 9114 section 5.2).
		rejectCtx, stopRejecting := context.WithCancel(ctx)
		rejectDone := make(chan struct{})
		go func() {
			defer close(rejectDone)
			s.rejectRequests(rejectCtx, acceptor, releaseLater)
		}()
		stopRejector := func() { stopRejecting(); <-rejectDone }
		defer stopRejector()
		// No request starts after GOAWAY, and each returns once ctx ends.
		done := make(chan struct{})
		go func() { tasks.Wait(); close(done) }()
		// After GOAWAY the client closes once its requests are done (RFC 9114
		// section 5.2), so the connection ending, however it does, is how the
		// drain completes. drainOutcome decides it once every request returned.
		ended := func() error {
			endedInDrain = true
			return context.Cause(ctx)
		}
		if err := control.WaitAcknowledged(ctx); err != nil {
			// The stream can see the client's close, with any code, before
			// ctx does. A failure while the connection lives, such as
			// STOP_SENDING on the control stream, is an error as before.
			if ctx.Err() != nil || peerClosed(err) {
				endedInDrain = true
			}
			return err
		}
		select {
		case <-done:
		case <-ctx.Done():
			return ended()
		}
		// Every request is done. Leave closing to the client, as quic-go's
		// server does: closing here can cut off response data the client has
		// received but not yet read, which some QUIC stacks discard on
		// CONNECTION_CLOSE. The connection ending ends this, and so does the
		// drain grace: then the deferred close ends it.
		if config.drainedHook != nil {
			config.drainedHook()
		}
		var grace <-chan time.Time
		if config.DrainGrace > 0 {
			timer := time.NewTimer(config.DrainGrace)
			defer timer.Stop()
			grace = timer.C
		}
		select {
		case <-ctx.Done():
			return ended()
		case <-grace:
		case <-config.DrainCutoff:
		}
		// Stop rejecting first: a failure it hits must count below.
		stopRejector()
		// The connection may have ended as the grace or cutoff fired; select
		// picks at random, so its ending, such as a protocol error, comes first.
		if ctx.Err() != nil {
			return ended()
		}
		// Every request has returned, so their failures are all in.
		drained = true
		failedMu.Lock()
		defer failedMu.Unlock()
		return failedInDrain
	}
	encoder, err := s.WaitEncoder(acceptCtx)
	if err != nil {
		if ctx.Err() == nil && acceptCtx.Err() != nil {
			return drain()
		}
		return err
	}
	request := config.Request
	request.Lifetime = parent
	request.ExtendedConnect = s.settings != nil && s.settings.CanReceiveExtendedConnect()
	request.Encoder, request.Decoder = encoder, s.decoder
	request.Abort = func(code uint64, reason string) {
		cause := &h3.Error{Code: code, Reason: reason}
		s.cancel(cause)
		abort(code, reason)
	}
	slots := make(chan struct{}, config.MaxActive)
	for {
		select {
		case slots <- struct{}{}:
		case <-acceptCtx.Done():
			return drain()
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if acceptCtx.Err() != nil {
			return drain()
		}
		stream, err := acceptor.AcceptRequest(acceptCtx)
		if err != nil {
			if ctx.Err() == nil && acceptCtx.Err() != nil {
				return drain()
			}
			return err
		}
		if stream == nil {
			return &h3.Error{Code: 0x102, Reason: "acceptor returned nil request stream"}
		}
		if uint64(stream.StreamID())%4 != 0 || uint64(stream.StreamID()) > wire.MaxVarint {
			return &h3.Error{Code: h3.StreamCreationError, Reason: "non-request stream in server request loop"}
		}
		select {
		case <-config.Drain:
			stopAccept()
		default:
		}
		// A stream can also arrive just as the idle period expires.
		if acceptCtx.Err() != nil || !idle.begin() {
			stream.CancelRead(0x10b)
			stream.CancelWrite(0x10b)
			if err := s.decoder.Cancel(uint64(stream.StreamID())); err != nil {
				return err
			}
			// Waiting for it here would hold back GOAWAY on the peer.
			releaseLater(stream)
			return drain()
		}
		if s.datagrams != nil {
			raw, ok := stream.(DatagramTransportStream)
			if !ok {
				return fmt.Errorf("http3: datagram server requires stream completion contexts")
			}
			bound, err := s.BindPendingDatagramStream(raw)
			if err != nil {
				stream.CancelRead(0x10c)
				stream.CancelWrite(0x10c)
				return err
			}
			stream = bound
		}
		if request.Priorities != nil {
			if err := request.Priorities.register(stream); err != nil {
				return err
			}
		}
		nextID = max(nextID, uint64(stream.StreamID())+4)
		tasks.Add(1)
		go func() {
			defer tasks.Done()
			// Priority state belongs to the admission slot. Finish removing it
			// before another request can acquire that slot and register itself.
			defer func() { <-slots }()
			defer idle.end()
			if request.Priorities != nil {
				defer request.Priorities.finish(uint64(stream.StreamID()))
			}
			err := ServeRequest(ctx, stream, request)
			// After GOAWAY a client that has read its response closes with
			// H3_NO_ERROR, and its CONNECTION_CLOSE need not acknowledge the
			// response's last packets. That close is its word that it is done,
			// so it counts as delivery, though the server cannot tell whether
			// the client read the response first. Release can report the close
			// before ctx does. A reset Release reports still fails; one after
			// the response's FIN is not reported (see http3/README.md).
			delivered := stream.Release(ctx)
			if delivered != nil && err == nil && draining.Load() && (gracefulPeerClose(delivered) || errors.Is(delivered, context.Canceled) && gracefulPeerClose(context.Cause(ctx))) {
				delivered = nil
			}
			if delivered != nil {
				if ctx.Err() == nil {
					s.cancel(delivered)
				}
				if err == nil {
					err = delivered
				}
			}
			if err != nil && draining.Load() {
				failedMu.Lock()
				if failedInDrain == nil {
					failedInDrain = err
				}
				failedMu.Unlock()
			}
			if err != nil && config.Report != nil {
				config.Report(ctx, uint64(stream.StreamID()), err)
			}
		}()
	}
}

// idleTimer expires once no request stream has been active for its period.
// A nil timer never expires.
type idleTimer struct {
	mu       sync.Mutex
	period   time.Duration
	timer    *time.Timer
	deadline time.Time // a callback before it lost a race with a new stream
	active   int
	expired  bool
}

func newIdleTimer(period time.Duration, expire func()) *idleTimer {
	t := &idleTimer{period: period, deadline: time.Now().Add(period)}
	t.timer = time.AfterFunc(period, func() { t.fire(expire) })
	return t
}
func (t *idleTimer) fire(expire func()) {
	t.mu.Lock()
	if t.active == 0 && !time.Now().Before(t.deadline) {
		t.expired = true
	}
	expired := t.expired
	t.mu.Unlock()
	if expired {
		expire()
	}
}

// begin counts a stream as active. It fails once the timer has expired.
func (t *idleTimer) begin() bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.expired {
		return false
	}
	t.active++
	t.timer.Stop()
	return true
}
func (t *idleTimer) end() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.active--; t.active == 0 && !t.expired {
		t.deadline = time.Now().Add(t.period)
		t.timer.Reset(t.period)
	}
}
func (t *idleTimer) hasExpired() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.expired
}

// rejectRequests resets every request stream accepted after GOAWAY with
// H3_REQUEST_REJECTED until ctx ends. release runs each stream's Release on
// its own, so a slow peer cannot hold up later rejections. An accept error
// means the connection or ctx has ended, which the session reports itself;
// failing the session here would race it and could mask a clean close.
// Failures after ctx ends are not reported: the drain has decided by then.
func (s *Session) rejectRequests(ctx context.Context, acceptor RequestAcceptor, release func(ServerRequestStream)) {
	for {
		stream, err := acceptor.AcceptRequest(ctx)
		if err != nil {
			return
		}
		stopping := ctx.Err() != nil
		fail := func(err error) {
			if !stopping {
				s.cancel(err)
			}
		}
		if stream == nil {
			fail(&h3.Error{Code: 0x102, Reason: "acceptor returned nil request stream"})
			return
		}
		if uint64(stream.StreamID())%4 != 0 || uint64(stream.StreamID()) > wire.MaxVarint {
			fail(&h3.Error{Code: h3.StreamCreationError, Reason: "non-request stream in server request loop"})
			return
		}
		stream.CancelRead(0x10b)
		stream.CancelWrite(0x10b)
		if err := s.decoder.Cancel(uint64(stream.StreamID())); err != nil {
			fail(err)
			return
		}
		release(stream)
		if stopping {
			return
		}
	}
}

// drainOutcome decides how a connection that ended after a drain's GOAWAY
// went, once every request has returned: failed, the first failure of a
// request running in the drain, if any; else cause if a local protocol error
// ended the connection; else nil, however else it ended, including a local
// abort with nothing in flight and a peer's or transport's error close.
// Per-request failures also reach Report.
func drainOutcome(cause, failed error) error {
	if failed != nil {
		return failed
	}
	var protocol *h3.Error
	if errors.As(cause, &protocol) {
		return cause
	}
	return nil
}
