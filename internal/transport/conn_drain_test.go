package transport

import "testing"

// One turn drains at most drainTurnBudget bytes across connections, in the
// order they were queued; connections the budget didn't reach, or that report
// more work, are queued for the next turn, and only progress counts as
// activity.
func TestDrainQueueTurnBudget(t *testing.T) {
	var q drainQueue
	var calls []int
	conns := make([]*Conn, 4)
	for i := range conns {
		c := &Conn{}
		i := i
		c.SetDrain(func(budget int) (int, bool, bool) {
			calls = append(calls, i)
			switch i {
			case 0:
				return drainTurnBudget / 2, false, false // finishes
			case 1:
				return drainTurnBudget / 2, true, false // budget cut it short
			default:
				return 0, false, true // parked: committed nothing
			}
		})
		conns[i] = c
		q.add(c)
	}
	q.add(conns[0]) // queued once only
	var touched []*Conn
	more := q.runDrains(func(c *Conn) { touched = append(touched, c) })
	if len(calls) != 2 || calls[0] != 0 || calls[1] != 1 {
		t.Fatal("first turn drained", calls)
	}
	if !more || len(q.order) != 3 || q.order[0] != conns[2] || q.order[1] != conns[3] || q.order[2] != conns[1] {
		t.Fatal("the rest were not requeued in order", more, len(q.order))
	}
	if len(touched) != 2 {
		t.Fatal("drains that committed bytes not reported as activity", len(touched))
	}
	calls, touched = nil, nil
	more = q.runDrains(func(c *Conn) { touched = append(touched, c) })
	if len(calls) != 3 || calls[0] != 2 || calls[1] != 3 || calls[2] != 1 {
		t.Fatal("second turn drained", calls)
	}
	if len(touched) != 1 || touched[0] != conns[1] {
		t.Fatal("a parked drain that committed nothing counted as activity")
	}
	if !conns[2].drainParked || !conns[3].drainParked || conns[0].drainParked {
		t.Fatal("parked state not recorded")
	}
	if !more || len(q.order) != 1 || q.order[0] != conns[1] {
		t.Fatal("budget-limited connection not requeued", len(q.order))
	}
}
