package quic

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

// A direction's context is the one that making it with the stream would have
// given, whenever it is first asked for: the first end wins, the stream's or
// the connection's.
func TestStreamEndMatchesEagerContext(t *testing.T) {
	type key struct{}
	deadline := time.Now().Add(time.Hour)
	stream, conn, again := errors.New("stream"), errors.New("connection"), errors.New("again")
	steps := map[string]func(end func(error), cancel context.CancelCauseFunc){
		"open":              func(func(error), context.CancelCauseFunc) {},
		"stream":            func(end func(error), _ context.CancelCauseFunc) { end(stream) },
		"stream twice":      func(end func(error), _ context.CancelCauseFunc) { end(stream); end(again) },
		"stream, no cause":  func(end func(error), _ context.CancelCauseFunc) { end(nil); end(again) },
		"connection":        func(_ func(error), cancel context.CancelCauseFunc) { cancel(conn) },
		"stream, then conn": func(end func(error), cancel context.CancelCauseFunc) { end(stream); cancel(conn) },
		"conn, then stream": func(end func(error), cancel context.CancelCauseFunc) { cancel(conn); end(stream) },
	}
	for name, step := range steps {
		for _, asked := range []string{"before", "after"} {
			t.Run(fmt.Sprintf("%s/asked %s", name, asked), func(t *testing.T) {
				timed, stop := context.WithDeadline(context.WithValue(context.Background(), key{}, "value"), deadline)
				defer stop()
				parent, cancel := context.WithCancelCause(timed)
				defer cancel(nil)
				eager, cancelEager := context.WithCancelCause(parent)
				e := streamEnd{parent: parent}
				if asked == "before" {
					e.context()
				}
				step(func(err error) {
					first := eager.Err() == nil
					cancelEager(err)
					if e.end(err) != first {
						t.Errorf("end(%v) reported %v", err, !first)
					}
				}, cancel)
				if got, want := e.ended(), context.Cause(eager); got != want {
					t.Fatalf("ended with %v, want %v", got, want)
				}
				got := e.context()
				if got.Err() != eager.Err() || context.Cause(got) != context.Cause(eager) {
					t.Fatalf("context has %v, %v, want %v, %v", got.Err(), context.Cause(got), eager.Err(), context.Cause(eager))
				}
				if got != e.context() {
					t.Fatal("a second call gave another context")
				}
				if at, ok := got.Deadline(); !ok || !at.Equal(deadline) {
					t.Fatal("the context lost the connection's deadline", at, ok)
				}
				if got.Value(key{}) != "value" {
					t.Fatal("the context lost the connection's values")
				}
				// It follows what happens next, too.
				step2 := errors.New("later")
				cancelEager(step2)
				e.end(step2)
				if context.Cause(got) != context.Cause(eager) || e.ended() != context.Cause(eager) {
					t.Fatalf("later: %v, %v, want %v", context.Cause(got), e.ended(), context.Cause(eager))
				}
			})
		}
	}
}

// A connection context that hit its deadline says so through a stream's.
func TestStreamEndKeepsParentDeadline(t *testing.T) {
	parent, cancel := context.WithDeadline(context.Background(), time.Unix(1, 0))
	defer cancel()
	e := streamEnd{parent: parent}
	e.end(errors.New("late"))
	if err := e.context().Err(); err != context.DeadlineExceeded || e.ended() != context.DeadlineExceeded {
		t.Fatal(err, e.ended())
	}
}

// Ends, reads of the cause and the first request for the context race.
func TestStreamEndConcurrent(t *testing.T) {
	for range 200 {
		parent, cancel := context.WithCancelCause(context.Background())
		e := streamEnd{parent: parent}
		var wg sync.WaitGroup
		for _, f := range []func(){
			func() { e.end(errors.New("a")) }, func() { e.end(errors.New("b")) }, func() { cancel(errors.New("c")) },
			func() { <-e.context().Done() }, func() { _ = e.ended() },
		} {
			wg.Go(f)
		}
		wg.Wait()
		if cause := context.Cause(e.context()); cause == nil || e.ended() != cause {
			t.Fatal(cause, e.ended())
		}
	}
}

// Ordinary use of a stream makes no context and no deadline state, which
// together were a fifth of a small request's allocations.
func TestStreamUseMakesNoContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, s := gatePair(t, ctx)
	st, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	peer, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 16)
	for err == nil {
		_, err = peer.Read(buf)
	}
	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	for name, e := range map[string]*streamEnd{"client send": &st.SendStream.sendEnd, "client receive": &st.SendStream.receiveEnd, "server send": &peer.SendStream.sendEnd, "server receive": &peer.SendStream.receiveEnd} {
		e.mu.Lock()
		if e.ctx != nil {
			t.Error(name, "has a context")
		}
		e.mu.Unlock()
	}
	for name, d := range map[string]*streamDeadline{"client": &st.SendStream.deadline, "server": &peer.SendStream.deadline} {
		d.mu.Lock()
		if d.ctx != nil {
			t.Error(name, "has a deadline context")
		}
		d.mu.Unlock()
	}
	if st.Context().Err() == nil || context.Cause(st.Context()) != ErrStreamClosed {
		t.Error("closed stream's context has cause", context.Cause(st.Context()))
	}
}

// An application's context that ends first, with the connection still open,
// stays the reason sending ended after a later CancelWrite, whose reset waits
// for credit behind a protected prefix.
func TestConnContextEndOutranksPendingReset(t *testing.T) {
	ended := errors.New("application ended")
	ct, st := dialTLS(t)
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	var end context.CancelCauseFunc
	tr := &Transport{Conn: udp, ConnContext: func(ctx context.Context, _ *ClientInfo) (context.Context, error) {
		ctx, end = context.WithCancelCause(ctx)
		return ctx, nil
	}}
	defer tr.Close()
	l, err := tr.Listen(st, &Config{EnableStreamResetPartialDelivery: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := DialAddr(ctx, l.Addr().String(), ct, &Config{InitialStreamReceiveWindow: 4, MaxStreamReceiveWindow: 4, EnableStreamResetPartialDelivery: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseWithError(0, "")
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := s.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write(make([]byte, 300)); err != nil {
		t.Fatal(err)
	}
	tx.SetReliableBoundary()
	// The context's end drops a stream the owner hasn't created yet.
	if err := s.server.DoConn(ctx, s.raw, func(*transport.ServerEndpoint) error { return nil }); err != nil {
		t.Fatal(err)
	}
	end(ended)
	tx.CancelWrite(5)
	if !tx.resetPending() {
		t.Fatal("the reset isn't waiting for credit")
	}
	if _, err := tx.Write([]byte{1}); !errors.Is(err, ended) {
		t.Error("write reports", err)
	}
	if err := tx.Close(); !errors.Is(err, ended) {
		t.Error("close reports", err)
	}
	if cause := context.Cause(tx.Context()); cause != ended {
		t.Error("context reports", cause)
	}
}
