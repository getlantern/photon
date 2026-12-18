package transport

import (
	"net"
	"net/netip"
	"testing"
	"time"
)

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
		c.SetDrain(func(budget int) (int, bool, bool, bool) {
			calls = append(calls, i)
			switch i {
			case 0:
				return drainTurnBudget / 2, false, false, false // finishes
			case 1:
				return drainTurnBudget / 2, true, false, false // budget cut it short
			default:
				return 0, false, true, false // parked: committed nothing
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

// A burst of nudges for one connection lists it once; after the owner takes
// the list, a later nudge lists it again.
func TestNudgeListsConnectionOnce(t *testing.T) {
	s := &UDPServer{nudge: make(chan struct{}, 1)}
	c := &Conn{}
	c.SetDrain(func(int) (int, bool, bool, bool) { return 0, false, false, false })
	for range 1000 {
		s.Nudge(c)
	}
	if len(s.nudged) != 1 {
		t.Fatal("a burst of nudges listed the connection", len(s.nudged), "times")
	}
	var q drainQueue
	s.takeNudged(&q)
	if len(q.order) != 1 || len(s.nudged) != 0 {
		t.Fatal("nudges not taken", len(q.order), len(s.nudged))
	}
	s.Nudge(c)
	if len(s.nudged) != 1 {
		t.Fatal("a nudge after the owner took the list was lost")
	}
}

// A drain that commits nothing but changes what waiters observe (a boundary
// applied, staging discarded) is activity: a waiter parked on the connection
// must wake.
func TestDrainChangeIsActivity(t *testing.T) {
	var q drainQueue
	c := &Conn{}
	c.SetDrain(func(int) (int, bool, bool, bool) { return 0, false, false, true })
	q.add(c)
	var touched []*Conn
	q.runDrains(func(c *Conn) { touched = append(touched, c) })
	if len(touched) != 1 {
		t.Fatal("a drain that changed state woke no one")
	}
}

// A drain wake is one of the endpoint's deadlines, and once due it marks the
// connection's drain parked and reports the connection as touched, so the
// owner's next turn runs the drain although nothing else happened on it.
func TestDrainWakeJoinsDeadlineAndFires(t *testing.T) {
	e, c := readyServerEndpoint(t, netip.MustParseAddrPort("192.0.2.1:4433"))
	now := time.Now()
	wake := now.Add(-time.Hour) // earlier than any timer the connection has
	c.SetDrainWake(wake)
	if got := e.Deadline(); !got.Equal(wake) {
		t.Fatal("the endpoint deadline ignores the drain wake", got.Sub(wake))
	}
	var touched []*Conn
	_ = e.handleTimeoutTouching(now, func(c *Conn) { touched = append(touched, c) })
	found := false
	for _, t := range touched {
		found = found || t == c
	}
	if !found || !c.drainParked || !c.DrainWake().IsZero() {
		t.Fatal("a due drain wake did not queue the drain", found, c.drainParked, c.DrainWake())
	}
}

// Once the owner has stopped, a nudge lists nothing: no turn would take it,
// and the list would keep the connection reachable from the stopped owner.
func TestNudgeAfterOwnerStopsListsNothing(t *testing.T) {
	for _, later := range []bool{false, true} {
		sink, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		defer sink.Close()
		socket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		e, c := readyServerEndpoint(t, sink.LocalAddr().(*net.UDPAddr).AddrPort())
		s, err := NewUDPServer(socket, e)
		if err != nil {
			t.Fatal(err)
		}
		s.Close()
		<-s.Done()
		if later {
			s.NudgeLater(c)
		} else {
			s.Nudge(c)
		}
		s.nudgeMu.Lock()
		listed := len(s.nudged)
		s.nudgeMu.Unlock()
		if listed != 0 || c.nudgedBy.Load() == s {
			t.Fatalf("later=%v: a nudge after the owner stopped listed the connection", later)
		}
	}
}
