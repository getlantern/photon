package transport

import (
	"container/list"
	"sync"
)

// acceptEntry is a queued connection and the endpoint that owns it.
type acceptEntry struct {
	conn  *Conn
	owner *ServerEndpoint
}

// acceptQueue is a listener's queue of connections ready for Accept, in
// readiness order. Endpoint owners push and remove connections; acceptors pop
// and wait without a round trip through an owner. With sharded owners
// (docs/SHARDING.md) every shard of a listener pushes onto one queue, so Accept
// sees one readiness order across shards.
//
// A pop only claims a candidate. The connection's owner still validates it
// (acceptPopped) before Accept returns it, because the connection may have
// failed, or the listener closed or restarted, after the push. The queue also
// mirrors the owner's listener generation and closed state, so a blocked
// acceptor learns of a close without asking the owner. It is safe for
// concurrent use.
type acceptQueue struct {
	mu         sync.Mutex
	ready      list.List
	nodes      map[*Conn]*list.Element
	generation uint64
	closed     bool
	wake       chan struct{} // closed on the next change, if anyone waits
}

func newAcceptQueue(generation uint64) *acceptQueue {
	return &acceptQueue{nodes: make(map[*Conn]*list.Element), generation: generation}
}

// notifyLocked wakes the waiters of the current wake channel. The caller holds mu.
func (q *acceptQueue) notifyLocked() {
	if q.wake != nil {
		close(q.wake)
		q.wake = nil
	}
}

// push appends a newly ready connection owned by owner. A connection is pushed
// at most once.
func (q *acceptQueue) push(c *Conn, owner *ServerEndpoint) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.nodes[c] == nil {
		q.nodes[c] = q.ready.PushBack(acceptEntry{conn: c, owner: owner})
		q.notifyLocked()
	}
}

// remove drops a connection that is no longer acceptable, if still queued.
func (q *acceptQueue) remove(c *Conn) {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if node := q.nodes[c]; node != nil {
		q.ready.Remove(node)
		delete(q.nodes, c)
	}
}

// len returns the number of queued connections.
func (q *acceptQueue) len() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.ready.Len()
}

// setState mirrors the owner's listener generation and closed state, waking
// acceptors so they observe it.
func (q *acceptQueue) setState(generation uint64, closed bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.generation, q.closed = generation, closed
	q.notifyLocked()
}

// pop claims the oldest queued connection for the listener generation, or for
// whichever listener is current when generation is zero, with the endpoint
// that must validate the claim. It returns ErrListenerClosed once that
// listener has closed or been replaced. With nothing queued it returns a
// channel closed on the queue's next change.
func (q *acceptQueue) pop(generation uint64) (acceptEntry, <-chan struct{}, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || (generation != 0 && generation != q.generation) {
		return acceptEntry{}, nil, ErrListenerClosed
	}
	if front := q.ready.Front(); front != nil {
		entry := q.ready.Remove(front).(acceptEntry)
		delete(q.nodes, entry.conn)
		return entry, nil, nil
	}
	if q.wake == nil {
		q.wake = make(chan struct{})
	}
	return acceptEntry{}, q.wake, nil
}
