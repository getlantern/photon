package transport

import "testing"

// queueBase must stay on the queue's array whichever way the queue grows,
// and releaseQueue must leave no item reachable through either.
func TestQueueBaseFollowsTheQueue(t *testing.T) {
	var s numberSpace
	sameArray := func() bool {
		if cap(s.queue) == 0 || cap(s.queueBase) == 0 {
			return false
		}
		return &s.queueBase[:cap(s.queueBase)][cap(s.queueBase)-1] == &s.queue[:cap(s.queue)][cap(s.queue)-1]
	}
	for range 3 {
		s.push(&sendItem{})
	}
	if !sameArray() {
		t.Fatal("push: queueBase is not on the queue's array")
	}
	// Grow past the array by every other route.
	for range 2 * cap(s.queue) {
		s.appendQueue(&sendItem{})
	}
	if !sameArray() {
		t.Fatal("appendQueue: queueBase kept an old array")
	}
	s.appendQueue(make([]*sendItem, 3*cap(s.queue))...)
	if !sameArray() {
		t.Fatal("appendQueue of many: queueBase kept an old array")
	}
	// Pop from the front as senders do, then push again: still one array.
	for range len(s.queue) / 2 {
		s.queue[0] = nil
		s.queue = s.queue[1:]
	}
	s.push(&sendItem{})
	if !sameArray() {
		t.Fatal("push after pops: queueBase is not on the queue's array")
	}
	base := s.queueBase[:cap(s.queueBase)]
	s.releaseQueue()
	if s.queue != nil || s.queueBase != nil {
		t.Fatal("releaseQueue kept a slice")
	}
	for i, item := range base {
		if item != nil {
			t.Fatalf("releaseQueue left item %d in the array", i)
		}
	}
}
