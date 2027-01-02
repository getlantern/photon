package quic

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

// A peer opening many streams makes no more prepared state than the bound
// until the application takes some: the highest ID's frame makes every lower
// stream acceptable at once.
func TestAcceptQueuePreparesAtMostTheBound(t *testing.T) {
	c, s := readPair(t, &Config{MaxIncomingStreams: 200})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var last *Stream
	for range 100 {
		st, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		last = st
	}
	if _, err := last.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	q := &s.accepts[0]
	deadline := time.Now().Add(2 * time.Second)
	for {
		q.mu.Lock()
		n := len(q.prepared)
		q.mu.Unlock()
		if n == maxPreparedAccepts {
			break
		}
		if n > maxPreparedAccepts || time.Now().After(deadline) {
			t.Fatalf("%d streams prepared, want %d", n, maxPreparedAccepts)
		}
		time.Sleep(5 * time.Millisecond)
	}
	for i := range 100 {
		st, err := s.AcceptStream(ctx)
		if err != nil {
			t.Fatal(i, err)
		}
		if st.StreamID() != StreamID(4*i) {
			t.Fatalf("accepted stream %d, want %d", st.StreamID(), 4*i)
		}
	}
}

// A cancelled context ends a waiting AcceptStream with its error, and the
// connection's end ends one with the connection's cause.
func TestAcceptQueueWaitEnds(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.AcceptStream(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("waiting accept ended with", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.AcceptUniStream(context.Background())
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	c.CloseWithError(9, "bye")
	select {
	case err := <-done:
		var app *ApplicationError
		if !errors.As(err, &app) || app.ErrorCode != 9 {
			t.Fatal("accept ended with", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the connection's end didn't end a waiting accept")
	}
}

// AcceptStream takes a prepared stream without the owner: it returns while
// the owner is held.
func TestAcceptQueueWithoutOwner(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	q := &s.accepts[0]
	for {
		q.mu.Lock()
		n := len(q.prepared)
		q.mu.Unlock()
		if n == 1 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("stream never prepared")
		}
		time.Sleep(time.Millisecond)
	}
	release := make(chan struct{})
	defer close(release)
	held := make(chan struct{})
	go s.server.Do(ctx, func(*transport.ServerEndpoint) error {
		close(held)
		<-release
		return nil
	})
	select {
	case <-held:
	case <-ctx.Done():
		t.Fatal("couldn't hold the owner")
	}
	got := make(chan error, 1)
	go func() {
		rx, err := s.AcceptStream(ctx)
		if err == nil {
			// Buffered data reads without the owner, too.
			var b [1]byte
			if n, rerr := rx.Read(b[:]); n != 1 || b[0] != 1 {
				err = errors.Join(errors.New("read before the owner accepted"), rerr)
			}
		}
		got <- err
	}()
	select {
	case err := <-got:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AcceptStream or its first read waited for the owner")
	}
}

// A stream the peer resets before the application accepts it keeps its
// stream credit until it's taken and released: the peer can't open another
// past its limit in between.
func TestAcceptQueueResetHoldsCredit(t *testing.T) {
	c, s := readPair(t, &Config{MaxIncomingUniStreams: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.CancelWrite(3)
	waitPrepared(t, ctx, &s.accepts[1], "the reset at the server", func(h *streamHandle) bool { return resetRecorded(h.recv) })
	if _, err := c.OpenUniStream(); err == nil {
		t.Fatal("the peer got credit back for a stream the application hasn't accepted")
	}
	_, err = s.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Taking the reset stream is all the application does: that returns its
	// credit, with nothing else to wake the server.
	short, cancelShort := context.WithTimeout(ctx, 2*time.Second)
	defer cancelShort()
	if _, err := c.OpenUniStreamSync(short); err != nil {
		t.Fatal("no credit after the application took the reset stream:", err)
	}
}

// A stream the peer stopped (STOP_SENDING) before the application accepted
// it reaches the application stopped: its watchers, attached when it was
// prepared, ended its send context with the peer's code, and a write fails.
func TestAcceptQueueStoppedStreamAttachedFirst(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	st.CancelRead(5)
	waitPrepared(t, ctx, &s.accepts[0], "STOP_SENDING at the server", func(h *streamHandle) bool { return h.sendEnd.context().Err() != nil })
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-rx.Context().Done():
	default:
		t.Fatal("accepted a stopped stream whose send context is still live")
	}
	var se *StreamError
	if err := context.Cause(rx.Context()); !errors.As(err, &se) || se.ErrorCode != 5 {
		t.Fatal("send context ended with", err)
	}
	if _, err := rx.Write([]byte{2}); !errors.As(err, &se) || se.ErrorCode != 5 {
		t.Fatal("a write to the stopped stream returned", err)
	}
}

// A stream the application took just before the peer closed the connection
// stays readable to its end, as an accepted one does.
func TestAcceptQueueTakenStreamSurvivesPeerClose(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	payload := []byte("complete before close")
	for range 20 {
		st, err := c.OpenUniStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Write(payload); err != nil {
			t.Fatal(err)
		}
		st.Close()
	}
	var taken []*ReceiveStream
	for range 20 {
		rx, err := s.AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		taken = append(taken, rx)
	}
	// Every stream complete at the server, FIN included, before the close.
	for i, rx := range taken {
		for !rx.recv.Complete() {
			if ctx.Err() != nil {
				t.Fatalf("stream %d never completed", i)
			}
			time.Sleep(time.Millisecond)
		}
	}
	c.CloseWithError(0, "")
	select {
	case <-s.Context().Done():
	case <-ctx.Done():
		t.Fatal("the peer's close never arrived")
	}
	for i, rx := range taken {
		got, err := io.ReadAll(rx)
		if err != nil || string(got) != string(payload) {
			t.Fatalf("stream %d after the peer closed: %q, %v", i, got, err)
		}
		// Watched since it was prepared: its receive context ended with the
		// stream's own end, not the connection's.
		if cause := context.Cause(rx.ReceiveContext()); !errors.Is(cause, io.EOF) {
			t.Fatalf("stream %d's receive context ended with %v", i, cause)
		}
	}
}

// The context Transport.ConnContext returned can end with the connection
// still open: accepting streams still works, as it did through the owner.
func TestAcceptQueueOutlivesConnContext(t *testing.T) {
	ct, st := dialTLS(t)
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	var cancelConn context.CancelCauseFunc
	tr := &Transport{Conn: udp, ConnContext: func(ctx context.Context, _ *ClientInfo) (context.Context, error) {
		ctx, cancelConn = context.WithCancelCause(ctx)
		return ctx, nil
	}}
	defer tr.Close()
	l, err := tr.Listen(st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := DialAddr(ctx, l.Addr().String(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseWithError(0, "")
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cancelConn(errors.New("the application's context ended"))
	<-s.Context().Done()
	tx, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal("accept after the ConnContext ended:", err)
	}
	if n, err := rx.Read(make([]byte, 1)); n != 1 {
		t.Fatal(n, err)
	}
}

// The endpoint's orderly shutdown, with no connection failure first, ends an
// AcceptStream already waiting.
func TestAcceptQueueWaitEndsOnShutdown(t *testing.T) {
	ct, st := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", st, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := DialAddr(ctx, l.Addr().String(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseWithError(0, "")
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.AcceptStream(context.Background())
		done <- err
	}()
	q := &s.accepts[0]
	for {
		q.mu.Lock()
		waiting := q.ready != nil
		q.mu.Unlock()
		if waiting {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("the acceptor never waited")
		}
		time.Sleep(time.Millisecond)
	}
	l.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("accept succeeded after shutdown")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the endpoint's shutdown didn't end a waiting accept")
	}
}

// A complete stream still prepared, which nobody took, isn't kept once the
// peer closes: the queue gives it back to the engine (Unprepare).
func TestAcceptQueuePeerCloseDropsUntaken(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte("never taken")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	// Complete at the server, FIN included, before the close: an incomplete
	// buffer is dropped either way.
	q := &s.accepts[1]
	for {
		q.mu.Lock()
		complete := len(q.prepared) == 1 && q.prepared[0].recv.Complete()
		q.mu.Unlock()
		if complete {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("stream never prepared")
		}
		time.Sleep(time.Millisecond)
	}
	c.CloseWithError(0, "")
	select {
	case <-s.Context().Done():
	case <-ctx.Done():
		t.Fatal("the peer's close never arrived")
	}
	var readErr error
	if err := s.server.Do(ctx, func(*transport.ServerEndpoint) error {
		_, readErr = s.raw.ReadStream(uint64(tx.StreamID()), make([]byte, 16))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if readErr == nil || errors.Is(readErr, io.EOF) {
		t.Fatal("the engine kept a stream nobody took:", readErr)
	}
}

// waitPrepared polls the queue, under its lock, until ok holds for its first
// prepared stream, or fails the test at ctx's deadline.
func waitPrepared(t *testing.T, ctx context.Context, q *acceptQueue, what string, ok func(*streamHandle) bool) {
	t.Helper()
	for {
		q.mu.Lock()
		done := len(q.prepared) > 0 && ok(q.prepared[0])
		q.mu.Unlock()
		if done {
			return
		}
		if ctx.Err() != nil {
			t.Fatal("timed out waiting:", what)
		}
		time.Sleep(time.Millisecond)
	}
}
