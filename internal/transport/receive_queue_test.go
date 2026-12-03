package transport

import (
	"math/rand/v2"
	"net/netip"
	"sync"
	"testing"
	"time"
)

func queued(i int) receivedUDP {
	return receivedUDP{peer: netip.AddrPortFrom(netip.IPv4Unspecified(), uint16(i))}
}

// The queue against a slice model: order kept, nothing lost, growth bounded,
// a notification pending exactly when a push made it non-empty.
func TestReceiveQueueMatchesModel(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		limit := 1 + r.IntN(40)
		q := newReceiveQueue(limit)
		var model []int
		next := 0
		for range 500 {
			if r.IntN(3) != 0 {
				ok, space := q.push(queued(next))
				if ok != (len(model) < limit) {
					t.Fatal("push", ok, len(model), limit)
				}
				if ok {
					if space != nil {
						t.Fatal("space on success")
					}
					if len(model) == 0 {
						select {
						case <-q.notify:
						default:
							t.Fatal("push into an empty queue did not notify")
						}
					}
					model = append(model, next)
					next++
				} else if space == nil {
					t.Fatal("full without a space channel")
				}
			} else {
				p, ok := q.pop()
				if ok != (len(model) > 0) {
					t.Fatal("pop", ok, len(model))
				}
				if ok {
					if int(p.peer.Port()) != model[0] {
						t.Fatal("order", p.peer.Port(), model[0])
					}
					model = model[1:]
				}
			}
			if q.len() != len(model) || len(q.ring) > limit {
				t.Fatal("size", q.len(), len(model), len(q.ring), limit)
			}
		}
	}
}

func TestReceiveQueueStartsSmall(t *testing.T) {
	q := newReceiveQueue(1024)
	if len(q.ring) != receiveQueueInitial {
		t.Fatal("initial ring", len(q.ring))
	}
	for i := range 100 {
		if ok, _ := q.push(queued(i)); !ok {
			t.Fatal("push", i)
		}
	}
	if len(q.ring) != 128 {
		t.Fatal("grown ring", len(q.ring))
	}
}

// Two readers blocked on a full queue both resume once the owner drains it,
// though nothing more is pushed.
func TestReceiveQueueWakesEveryBlockedReader(t *testing.T) {
	const limit = 8
	q := newReceiveQueue(limit)
	for i := range limit {
		q.push(queued(i))
	}
	stop := make(chan struct{})
	s := &UDPServer{stop: stop, done: make(chan struct{})}
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.deliver(q, queued(limit+i), nil) != delivered {
				t.Error("not delivered")
			}
		}()
	}
	deadline := time.Now().Add(time.Second)
	for {
		q.mu.Lock()
		waiting := q.space != nil
		q.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("readers never blocked")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * time.Millisecond) // let the second reader block too
	for range limit {
		if _, ok := q.pop(); !ok {
			t.Fatal("pop")
		}
	}
	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(time.Second):
		close(stop)
		t.Fatal("a blocked reader was left blocked")
	}
	if q.len() != 2 {
		t.Fatal("both readers' datagrams queued", q.len())
	}
}

// One notification stands for a full queue: an owner taking bounded bursts
// and re-arming while datagrams remain processes all of them, and frees a
// reader blocked on the full queue, with nothing more pushed.
func TestReceiveQueueProgressAcrossBursts(t *testing.T) {
	const limit = 256
	q := newReceiveQueue(limit)
	for i := range limit {
		q.push(queued(i))
	}
	s := &UDPServer{stop: make(chan struct{}), done: make(chan struct{})}
	blocked := make(chan deliverResult, 1)
	go func() { blocked <- s.deliver(q, queued(limit), nil) }()
	got := 0
	for got < limit+1 {
		select {
		case <-q.notify:
		case <-time.After(time.Second):
			t.Fatal("owner left waiting with datagrams queued", got, q.len())
		}
		for range maxReceiveBurst {
			p, ok := q.pop()
			if !ok {
				break
			}
			if int(p.peer.Port()) != got {
				t.Fatal("order", p.peer.Port(), got)
			}
			got++
		}
		if q.len() > 0 {
			q.rearm()
		}
	}
	if r := <-blocked; r != delivered {
		t.Fatal("blocked reader", r)
	}
}

func TestReceiveQueueStopReleasesBlockedReader(t *testing.T) {
	q := newReceiveQueue(1)
	q.push(queued(0))
	stop := make(chan struct{})
	s := &UDPServer{stop: stop, done: make(chan struct{})}
	result := make(chan deliverResult, 1)
	go func() { result <- s.deliver(q, queued(1), nil) }()
	close(stop)
	select {
	case r := <-result:
		if r != deliverStopped {
			t.Fatal(r)
		}
	case <-time.After(time.Second):
		t.Fatal("stop did not release the reader")
	}
	targetDone := make(chan struct{})
	close(targetDone)
	if r := (&UDPServer{stop: make(chan struct{}), done: make(chan struct{})}).deliver(q, queued(1), targetDone); r != deliverDropped {
		t.Fatal("stopped target", r)
	}
}
