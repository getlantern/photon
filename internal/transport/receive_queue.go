package transport

import (
	"sync"
	"time"
)

// receiveQueue carries datagrams from socket readers to their owner
// (docs/HANDOFFS.md, step 1). It is a ring behind a mutex that starts small
// and doubles under load up to a bound, so an idle owner holds a few entries
// and a busy one what it needs.
//
// A reader notifies the owner only when it makes the queue non-empty, through
// a one-slot channel, so a burst that arrives while the owner is busy adds no
// wake-ups. The owner takes a bounded burst per turn and, when it leaves
// datagrams behind, re-arms the notification itself.
//
// A full queue blocks its readers rather than dropping, leaving datagrams in
// the kernel's socket buffer. They wait on a broadcast that the owner raises
// once the queue is half empty, and each then tries again.
type receiveQueue struct {
	mu      sync.Mutex
	ring    []receivedUDP
	head, n int
	limit   int
	space   chan struct{} // closed when room appears; nil while no reader waits
	notify  chan struct{} // one slot: the queue has datagrams
	peak    int           // most entries held since since
	since   time.Time     // start of the current shrink interval
	after   time.Duration // the shrink interval: receiveQueueShrinkInterval, shorter in tests
}

const receiveQueueInitial = 8

// receiveQueueShrinkInterval is how long an enlarged ring must stay mostly
// unused before it shrinks. A bulk flow empties the queue at nearly every
// burst, so shrinking on each drain would reallocate on every burst.
const receiveQueueShrinkInterval = time.Second

func newReceiveQueue(limit int) *receiveQueue {
	return &receiveQueue{
		ring:   make([]receivedUDP, min(receiveQueueInitial, limit)),
		limit:  limit,
		notify: make(chan struct{}, 1),
		after:  receiveQueueShrinkInterval,
	}
}

// push appends p. When the queue is full it returns false and a channel that
// closes once there may be room.
func (q *receiveQueue) push(p receivedUDP) (bool, <-chan struct{}) {
	q.mu.Lock()
	if q.n == len(q.ring) {
		if len(q.ring) >= q.limit {
			if q.space == nil {
				q.space = make(chan struct{})
			}
			space := q.space
			q.mu.Unlock()
			return false, space
		}
		q.grow()
	}
	q.ring[(q.head+q.n)%len(q.ring)] = p
	q.n++
	q.peak = max(q.peak, q.n)
	first := q.n == 1
	q.mu.Unlock()
	if first {
		q.rearm()
	}
	return true, nil
}

func (q *receiveQueue) grow() { q.resize(min(2*len(q.ring), q.limit)) }

func (q *receiveQueue) resize(size int) {
	ring := make([]receivedUDP, size)
	if end := q.head + q.n; end <= len(q.ring) {
		copy(ring, q.ring[q.head:end])
	} else {
		k := copy(ring, q.ring[q.head:])
		copy(ring[k:], q.ring[:end-len(q.ring)])
	}
	q.ring, q.head = ring, 0
}

// maybeShrink ends the shrink interval if it has run its length, shrinking
// the ring when it held no more than a quarter of its entries throughout:
// to twice that peak, rounded up to a power of two, and never below its
// initial size. It reports whether the ring is still enlarged, so the owner
// knows to check again even if no datagram arrives.
func (q *receiveQueue) maybeShrink(now time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	initial := min(receiveQueueInitial, q.limit)
	if len(q.ring) <= initial {
		q.peak, q.since = q.n, now
		return false
	}
	if q.since.IsZero() {
		q.peak, q.since = q.n, now
		return true
	}
	if now.Sub(q.since) < q.after {
		return true
	}
	if q.peak <= len(q.ring)/4 {
		size := initial
		for size < 2*q.peak {
			size *= 2
		}
		q.resize(size)
	}
	q.peak, q.since = q.n, now
	return len(q.ring) > initial
}

func (q *receiveQueue) shrinkInterval() time.Duration {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.after
}

// pop takes the oldest datagram.
func (q *receiveQueue) pop() (receivedUDP, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.n == 0 {
		return receivedUDP{}, false
	}
	p := q.ring[q.head]
	q.ring[q.head] = receivedUDP{}
	q.head = (q.head + 1) % len(q.ring)
	q.n--
	if q.space != nil && q.n <= q.limit/2 {
		close(q.space)
		q.space = nil
	}
	return p, true
}

func (q *receiveQueue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.n
}

// capacity is the queue's bound.
func (q *receiveQueue) capacity() int { return q.limit }

// rearm makes the notification pending, if it isn't already.
func (q *receiveQueue) rearm() {
	select {
	case q.notify <- struct{}{}:
	default:
	}
}
