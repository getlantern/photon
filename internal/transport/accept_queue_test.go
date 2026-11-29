package transport

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

func TestAcceptQueueOrderAndRemoval(t *testing.T) {
	q := newAcceptQueue(1)
	a, b, c := new(Conn), new(Conn), new(Conn)
	q.push(a)
	q.push(b)
	q.push(a) // A connection is queued at most once.
	q.push(c)
	q.remove(b)
	q.remove(b)
	for _, want := range []*Conn{a, c} {
		got, _, err := q.pop(1)
		if err != nil || got != want {
			t.Fatal("pop out of readiness order", got, err)
		}
	}
	if got, wake, err := q.pop(0); got != nil || wake == nil || err != nil {
		t.Fatal("empty queue did not return a wake channel", got, err)
	}
	if q.len() != 0 || len(q.nodes) != 0 {
		t.Fatal("queue retained entries")
	}
	var nilQueue *acceptQueue
	nilQueue.remove(a)
	if nilQueue.len() != 0 {
		t.Fatal("nil queue reported entries")
	}
}

func TestAcceptQueueListenerState(t *testing.T) {
	q := newAcceptQueue(1)
	c := new(Conn)
	q.push(c)
	if _, _, err := q.pop(2); !errors.Is(err, ErrListenerClosed) {
		t.Fatal("another generation's handle popped", err)
	}
	q.setState(1, true)
	for _, generation := range []uint64{0, 1} {
		if _, _, err := q.pop(generation); !errors.Is(err, ErrListenerClosed) {
			t.Fatal("closed listener popped", generation, err)
		}
	}
	q.setState(2, false)
	if _, _, err := q.pop(1); !errors.Is(err, ErrListenerClosed) {
		t.Fatal("replaced listener's handle popped", err)
	}
	if got, _, err := q.pop(2); got != c || err != nil {
		t.Fatal("current listener could not pop", got, err)
	}
}

func TestAcceptQueueWakes(t *testing.T) {
	q := newAcceptQueue(1)
	for name, change := range map[string]func(){
		"push":  func() { q.push(new(Conn)) },
		"state": func() { q.setState(1, false) },
	} {
		for {
			if c, _, _ := q.pop(1); c == nil {
				break
			}
		}
		_, wake, _ := q.pop(1)
		select {
		case <-wake:
			t.Fatal("woke before any change", name)
		default:
		}
		change()
		select {
		case <-wake:
		default:
			t.Fatal("change did not wake waiters", name)
		}
	}
	// Removal can only make the queue emptier, so it wakes nobody.
	c := new(Conn)
	q.push(c)
	q.remove(c)
	_, wake, _ := q.pop(1)
	q.remove(c)
	select {
	case <-wake:
		t.Fatal("removal woke waiters")
	default:
	}
}

func TestAcceptQueueConcurrentPopsClaimOnce(t *testing.T) {
	const producers, perProducer, consumers = 4, 500, 4
	q := newAcceptQueue(1)
	var claimed sync.Map
	var produced, consumed sync.WaitGroup
	done := make(chan struct{})
	for range producers {
		produced.Add(1)
		go func() {
			defer produced.Done()
			for range perProducer {
				q.push(new(Conn))
			}
		}()
	}
	total := make(chan int, consumers)
	for range consumers {
		consumed.Add(1)
		go func() {
			defer consumed.Done()
			n := 0
			for {
				c, wake, err := q.pop(1)
				if err != nil {
					t.Error(err)
					return
				}
				if c != nil {
					if _, dup := claimed.LoadOrStore(c, true); dup {
						t.Error("connection claimed twice")
					}
					n++
					continue
				}
				select {
				case <-wake:
				case <-done:
					total <- n
					return
				}
			}
		}()
	}
	produced.Wait()
	for q.len() != 0 {
		time.Sleep(time.Millisecond)
	}
	close(done)
	consumed.Wait()
	close(total)
	sum := 0
	for n := range total {
		sum += n
	}
	if sum != producers*perProducer {
		t.Fatal("pops lost or duplicated connections", sum)
	}
}

func TestAcceptBlockedWaiterSeesListenerClose(t *testing.T) {
	q := newAcceptQueue(1)
	s := &UDPServer{accepts: q, done: make(chan struct{})}
	result := make(chan error, 1)
	go func() {
		_, _, err := s.AcceptListener(context.Background(), 1)
		result <- err
	}()
	time.Sleep(10 * time.Millisecond)
	q.setState(1, true)
	select {
	case err := <-result:
		if !errors.Is(err, ErrListenerClosed) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("blocked Accept missed the listener close")
	}
	ctx, cancel := context.WithCancel(context.Background())
	q.setState(2, false)
	go func() {
		_, _, err := s.AcceptListener(ctx, 2)
		result <- err
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(s.done)
	if _, _, err := s.AcceptListener(context.Background(), 2); !errors.Is(err, ErrEndpointClosed) {
		t.Fatal("closed server accepted", err)
	}
}

// A pop only claims a candidate: if the listener closes before the owner
// validates the claim, Accept must fail rather than hand out a connection the
// close already refused.
func TestAcceptPoppedRevalidatesOnOwner(t *testing.T) {
	client, c := testPair(t, wire.Version1)
	drivePair(t, client, c, false, false)
	codec, _ := token.NewRetryTokens([32]byte{8}, nil, time.Minute)
	e, _ := NewServerEndpoint(Config{Version: wire.Version1, TLS: c.config.TLS}, codec, 1)
	defer e.Close()
	peer := netip.MustParseAddrPort("192.0.2.1:1234")
	if err := e.router.Add(c, peer); err != nil {
		t.Fatal(err)
	}
	e.conns = append(e.conns, c)
	if err := e.sync(c); err != nil {
		t.Fatal(err)
	}
	popped, _, err := e.accepts.pop(1)
	if popped != c || err != nil {
		t.Fatal("ready connection not queued", err)
	}
	e.CloseListener(time.Unix(300, 0))
	if _, ok, err := e.acceptPopped(c, 1); ok || !errors.Is(err, ErrListenerClosed) {
		t.Fatal("claim survived the listener close", err)
	}
	if e.accepted[c] || !(c.Closing() || c.closed) {
		t.Fatal("listener close did not refuse the claimed connection")
	}
	if _, ok, err := e.acceptPopped(c, 0); ok || !errors.Is(err, ErrListenerClosed) {
		t.Fatal("generation-free claim survived the listener close", err)
	}
}

func TestAcceptPoppedSkipsFailedAndMarksAccepted(t *testing.T) {
	client, c := testPair(t, wire.Version1)
	drivePair(t, client, c, false, false)
	codec, _ := token.NewRetryTokens([32]byte{8}, nil, time.Minute)
	e, _ := NewServerEndpoint(Config{Version: wire.Version1, TLS: c.config.TLS}, codec, 1)
	defer e.Close()
	peer := netip.MustParseAddrPort("192.0.2.1:1234")
	if err := e.router.Add(c, peer); err != nil {
		t.Fatal(err)
	}
	e.conns = append(e.conns, c)
	if _, ok, err := e.acceptPopped(c, 2); ok || !errors.Is(err, ErrListenerClosed) {
		t.Fatal("stale generation accepted", err)
	}
	got, ok, err := e.acceptPopped(c, 1)
	if !ok || err != nil || got != peer || !e.accepted[c] {
		t.Fatal("valid claim not accepted", got, ok, err)
	}
	c.Close()
	if _, ok, err := e.acceptPopped(c, 1); ok || err != nil {
		t.Fatal("closed connection accepted", ok, err)
	}
	if len(e.conns) != 0 || len(e.router.entries) != 0 {
		t.Fatal("closed claim not disposed")
	}
	e.Close()
	if _, _, err := e.acceptPopped(c, 1); !errors.Is(err, ErrEndpointClosed) {
		t.Fatal(err)
	}
}

// A connection can fail after it was queued but before its claim is
// validated; Accept skips it without accepting or disposing of it.
func TestAcceptPoppedSkipsConnectionFailedAfterPop(t *testing.T) {
	client, c := testPair(t, wire.Version1)
	drivePair(t, client, c, false, false)
	codec, _ := token.NewRetryTokens([32]byte{8}, nil, time.Minute)
	e, _ := NewServerEndpoint(Config{Version: wire.Version1, TLS: c.config.TLS}, codec, 1)
	defer e.Close()
	if err := e.router.Add(c, netip.MustParseAddrPort("192.0.2.1:1234")); err != nil {
		t.Fatal(err)
	}
	e.conns = append(e.conns, c)
	c.beginDraining(ErrPeerClosed, time.Unix(200, 0))
	if _, ok, err := e.acceptPopped(c, 1); ok || err != nil {
		t.Fatal("draining connection accepted", ok, err)
	}
	if e.accepted[c] || len(e.router.entries) != 1 {
		t.Fatal("skipping a failed claim accepted it or released its draining route")
	}
}
