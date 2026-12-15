package quic

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

// blockedRead returns a server stream with its one byte read, and a Read on
// it that waits, with no deadline ever set, for data that never comes.
func blockedRead(t *testing.T, ctx context.Context, c, s *Conn) (*ReceiveStream, chan error) {
	t.Helper()
	tx, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := rx.Read(make([]byte, 1)); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := rx.Read(make([]byte, 1))
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatal("read didn't wait", err)
	case <-time.After(50 * time.Millisecond):
	}
	return rx, done
}

// A read waiting on a stream that never had a deadline waits on the stream
// alone; a deadline set meanwhile still reaches it.
func TestReadWokenByLaterDeadline(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rx, done := blockedRead(t, ctx, c, s)
	rx.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	select {
	case err := <-done:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal("read ended with", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a deadline set while the read waited didn't end it")
	}
}

// An endpoint shutting down, which ends its connections without failing
// them, ends a waiting read with the connection's cause, as it did when
// reads also waited on the connection's context.
func TestReadEndsOnEndpointShutdown(t *testing.T) {
	ct, st := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", st, nil)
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
	_, done := blockedRead(t, ctx, c, s)
	l.Close()
	select {
	case err := <-done:
		if want := s.connectionError(transport.ErrEndpointClosed); err == nil || err.Error() != want.Error() {
			t.Fatalf("read ended with %v, want %v", err, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the endpoint's shutdown didn't end a waiting read")
	}
}

// The context Transport.ConnContext returned can end with the connection
// still open; a read waiting without a deadline still ends with its cause.
func TestReadEndsWithConnContext(t *testing.T) {
	for _, before := range []bool{false, true} {
		t.Run(map[bool]string{false: "while-waiting", true: "before-read"}[before], func(t *testing.T) { testReadEndsWithConnContext(t, before) })
	}
}

// testReadEndsWithConnContext ends the context either while a read waits, or
// before a read on a stream with data buffered: what's buffered comes first,
// then the cause.
func testReadEndsWithConnContext(t *testing.T, before bool) {
	ct, st := dialTLS(t)
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	cause := errors.New("the application ended this connection")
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
	if before {
		tx, err := c.OpenUniStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		rx, err := s.AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := rx.Read(make([]byte, 1)); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		if _, err := tx.Write([]byte("abc")); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 3)
		if n, err := rx.Peek(buf); n != 3 || err != nil {
			t.Fatal("test needs the bytes buffered", n, err)
		}
		cancelConn(cause)
		<-s.Context().Done()
		if n, err := rx.Read(buf); n != 3 || err != nil || string(buf) != "abc" {
			t.Fatalf("read %d bytes, %q, %v after the context ended: buffered data comes first", n, buf[:n], err)
		}
		if _, err := rx.Read(buf); !errors.Is(err, cause) {
			t.Fatal("then the read ended with", err)
		}
		return
	}
	_, done := blockedRead(t, ctx, c, s)
	cancelConn(cause)
	select {
	case err := <-done:
		if !errors.Is(err, cause) {
			t.Fatal("read ended with", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the end of the ConnContext context didn't end a waiting read")
	}
}

// A deadline that has expired by the time a woken read resumes fails it,
// even if data arrived meanwhile: the read hands off to the timed path
// before it reads anything. The test holds the read just after its wake
// (doneWaiting's lock) while the deadline is set and the data arrives.
func TestReadExpiredDeadlineBeatsDataAfterWake(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := rx.Read(make([]byte, 1)); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := rx.Read(make([]byte, 8))
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	s.waitingMu.Lock()
	rx.SetReadDeadline(time.Now().Add(-time.Second))
	if _, err := tx.Write([]byte("late")); err != nil {
		s.waitingMu.Unlock()
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // the data arrives while the read is held
	s.waitingMu.Unlock()
	select {
	case err := <-done:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal("a read past its deadline returned", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read didn't return")
	}
}

// The same race with the connection's context ending while the read
// registers (waitRead finds it ended): the deadline still wins. The test
// holds the registry's lock so the read blocks inside waitRead while the
// context ends, the expired deadline is set and the data arrives.
func TestReadExpiredDeadlineBeatsDataAfterContextEnd(t *testing.T) {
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
	tx, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := rx.Read(make([]byte, 1)); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	s.waitingMu.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := rx.Read(make([]byte, 8))
		done <- err
	}()
	time.Sleep(50 * time.Millisecond) // the read blocks inside waitRead
	cancelConn(errors.New("ended"))
	rx.SetReadDeadline(time.Now().Add(-time.Second))
	if _, err := tx.Write([]byte("late")); err != nil {
		s.waitingMu.Unlock()
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // the data arrives while the read is held
	s.waitingMu.Unlock()
	select {
	case err := <-done:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal("a read past its deadline returned", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read didn't return")
	}
}
