package quic

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

// Close racing what else ends sending: whichever comes first is what Close,
// Context and later writes all report.
func TestCloseRacesAgree(t *testing.T) {
	for name, end := range map[string]func(c *Conn, tx *Stream){
		"CancelWrite":    func(_ *Conn, tx *Stream) { tx.CancelWrite(5) },
		"CloseWithError": func(c *Conn, _ *Stream) { c.CloseWithError(7, "") },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for i := range 40 {
				// A connection ends once, so race its end with several streams.
				c, _ := partialResetPair(t, true, prefixWindow)
				var streams []*Stream
				for range 20 {
					tx, err := c.OpenStreamSync(ctx)
					if err != nil {
						t.Fatal(err)
					}
					streams = append(streams, tx)
				}
				var wg sync.WaitGroup
				closed := make([]error, len(streams))
				// Line the calls up on the staging lock.
				st := &c.staging
				st.mu.Lock()
				for j, tx := range streams {
					if j%2 == 0 {
						tx.Context() // made before the race, or after it
					}
					wg.Go(func() { closed[j] = tx.Close() })
					wg.Go(func() { end(c, tx) })
				}
				time.Sleep(time.Millisecond)
				st.mu.Unlock()
				wg.Wait()
				for j, tx := range streams {
					want := closed[j]
					if want == nil {
						want = ErrStreamClosed
					}
					_, empty := tx.Write(nil)
					_, full := tx.Write([]byte{1})
					for what, got := range map[string]error{"context": context.Cause(tx.Context()), "empty write": empty, "write": full} {
						if got == nil || got.Error() != want.Error() {
							t.Fatalf("round %d: Close returned %v, %s reports %v", i, closed[j], what, got)
						}
					}
				}
				c.CloseWithError(0, "")
			}
		})
	}
}

// endHook is a context that runs hook when a streamEnd checks it to end.
type endHook struct {
	context.Context
	hook func()
}

func (h endHook) Err() error { h.hook(); return h.Context.Err() }

// Close ends sending under the staging lock that requests its FIN. A
// CancelWrite that took the lock between the two would discard the FIN and end
// sending first, after Close had succeeded.
func TestCloseEndsSendingWithItsFIN(t *testing.T) {
	c, _ := partialResetPair(t, true, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	tx.SendStream.sendEnd.parent = endHook{tx.SendStream.sendEnd.parent, func() {
		checked++
		if c.staging.mu.TryLock() {
			c.staging.mu.Unlock()
			t.Error("Close ended sending without the staging lock")
		}
	}}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	if checked == 0 {
		t.Fatal("the test saw no end")
	}
}

// A connection failure that shows before the connection's context ends keeps
// a Close from ending sending first.
func TestStreamEndUnlessFailed(t *testing.T) {
	e := streamEnd{parent: context.Background()}
	if e.endUnless(func() error { return errors.New("failed") }, ErrStreamClosed) || e.ended() != nil {
		t.Fatal("ended after the failure with", e.ended())
	}
	if !e.endUnless(func() error { return nil }, ErrStreamClosed) || e.ended() != ErrStreamClosed {
		t.Fatal("not ended:", e.ended())
	}
}

// A write or Close that loses the staging lock to a CancelWrite, itself after
// the end of the application's context, reports that context's cause.
func TestStagingRaceKeepsFirstCause(t *testing.T) {
	for name, op := range map[string]func(*Stream) error{
		"write": func(tx *Stream) error { _, err := tx.Write([]byte{1}); return err },
		"close": func(tx *Stream) error { return tx.Close() },
		"timed write": func(tx *Stream) error {
			tx.SetWriteDeadline(time.Now().Add(time.Hour))
			_, err := tx.Write([]byte{1})
			return err
		},
		"timed close": func(tx *Stream) error { tx.SetWriteDeadline(time.Now().Add(time.Hour)); return tx.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			ended := errors.New("application ended")
			s, end := connContextPair(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			tx, err := s.OpenStreamSync(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.server.DoConn(ctx, s.raw, func(*transport.ServerEndpoint) error { return nil }); err != nil {
				t.Fatal(err) // the stream must exist before the context ends
			}
			st := &s.staging
			st.mu.Lock()
			result := make(chan error, 1)
			go func() { result <- op(tx) }()
			time.Sleep(20 * time.Millisecond) // op waits for the lock
			end(ended)
			tx.st.reset = &pendingReset{code: 5} // as CancelWrite does with a staged prefix
			tx.endSendLocked(5)
			st.mu.Unlock()
			if err := <-result; !errors.Is(err, ended) {
				t.Error("reports", err)
			}
			if cause := context.Cause(tx.Context()); cause != ended {
				t.Error("context reports", cause)
			}
			st.mu.Lock()
			tx.st.reset = nil
			st.mu.Unlock()
		})
	}
}

// A stream reset before its connection closed keeps reporting the reset once
// the connection's owner has stopped, however much is written.
func TestResetOutlivesStoppedOwner(t *testing.T) {
	c, _ := partialResetPair(t, true, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.CancelWrite(5)
	c.CloseWithError(7, "")
	select {
	case <-c.server.Done():
	case <-ctx.Done():
		t.Fatal("the owner didn't stop")
	}
	for name, op := range map[string]func() error{
		"empty write":   func() error { _, err := tx.Write(nil); return err },
		"small write":   func() error { _, err := tx.Write([]byte{1}); return err },
		"large write":   func() error { _, err := tx.Write(make([]byte, largeWrite)); return err },
		"limited write": func() error { _, err := tx.WriteWithLimit([]byte{1}, nil); return err },
		"TryWriteAll":   func() error { return tx.TryWriteAll([]byte{1}) },
		"close":         func() error { return tx.Close() },
	} {
		var reset *StreamError
		if err := op(); !errors.As(err, &reset) || reset.ErrorCode != 5 {
			t.Error(name, "reports", err)
		}
	}
}

// connContextPair is a server connection whose context the application ends.
func connContextPair(t *testing.T) (*Conn, context.CancelCauseFunc) {
	t.Helper()
	ct, st := dialTLS(t)
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { udp.Close() })
	var end context.CancelCauseFunc
	tr := &Transport{Conn: udp, ConnContext: func(ctx context.Context, _ *ClientInfo) (context.Context, error) {
		ctx, end = context.WithCancelCause(ctx)
		return ctx, nil
	}}
	t.Cleanup(func() { tr.Close() })
	l, err := tr.Listen(st, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := DialAddr(ctx, l.Addr().String(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.CloseWithError(0, "") })
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return s, end
}
