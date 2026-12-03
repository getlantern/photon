package transport

import "sync"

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
}

const receiveQueueInitial = 8

func newReceiveQueue(limit int) *receiveQueue {
	return &receiveQueue{
		ring:   make([]receivedUDP, min(receiveQueueInitial, limit)),
		limit:  limit,
		notify: make(chan struct{}, 1),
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
	first := q.n == 1
	q.mu.Unlock()
	if first {
		q.rearm()
	}
	return true, nil
}

func (q *receiveQueue) grow() {
	ring := make([]receivedUDP, min(2*len(q.ring), q.limit))
	k := copy(ring, q.ring[q.head:])
	copy(ring[k:], q.ring[:q.head])
	q.ring, q.head = ring, 0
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
