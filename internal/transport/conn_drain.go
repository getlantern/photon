package transport

import "time"

// DrainFunc moves a connection's staged application writes into the engine
// (docs/ASYNC_WRITES.md). It runs on the connection's owner and may commit at
// most budget bytes. It reports how many it committed, whether runnable work
// remains that the budget cut short (served again on the owner's next turn),
// whether work remains that is parked: blocked on flow-control credit or
// send-queue room, and so worth retrying only after activity on the connection,
// and whether it changed state that waiters observe although it committed
// nothing (a reliable boundary applied, staging discarded).
type DrainFunc func(budget int) (used int, more, parked, changed bool)

// drainTurnBudget bounds the bytes one owner turn drains across all
// connections, as the send pass bounds datagrams, so a burst of writers can't
// delay packets, timers and commands.
const drainTurnBudget = 256 << 10

// SetDrain registers c's drain function. Call it on the owner (inside Do or
// DoConn); nil removes it.
func (c *Conn) SetDrain(f DrainFunc) { c.drain = f }

// SetDrainWake asks the owner to run c's drain at t even if it stays parked
// with no activity on the connection; the zero time cancels it. Call it on the
// owner, from the drain.
func (c *Conn) SetDrainWake(t time.Time) { c.drainWake = t }

// DrainWake returns the time set by SetDrainWake. Call it on the owner.
func (c *Conn) DrainWake() time.Time { return c.drainWake }

// Nudge asks the owner of c to run c's drain function on its next turn. It is
// safe from any goroutine, never blocks, and is cheap to repeat.
func (s *UDPServer) Nudge(c *Conn) {
	if c.nudgedBy.Load() != s {
		s.nudgeMu.Lock()
		// Under the lock, so takeNudged's clearing and this listing are
		// ordered: a nudge after the swap lists the connection again.
		if c.nudgedBy.Load() != s && !s.nudgeStopped {
			c.nudgedBy.Store(s)
			s.nudged = append(s.nudged, c)
		}
		s.nudgeMu.Unlock()
	}
	select {
	case s.nudge <- struct{}{}:
	default:
	}
}

// NudgeLater lists c for a drain on the owner's next turn, without waking
// the owner for one: for work nothing waits on, which can ride whatever wakes
// it next (takeNudged runs every turn).
func (s *UDPServer) NudgeLater(c *Conn) {
	if c.nudgedBy.Load() != s {
		s.nudgeMu.Lock()
		if c.nudgedBy.Load() != s && !s.nudgeStopped {
			c.nudgedBy.Store(s)
			s.nudged = append(s.nudged, c)
		}
		s.nudgeMu.Unlock()
	}
}

// drainQueue is the owner's ordered set of connections whose drain should
// run: nudged by writers, or parked and since active.
type drainQueue struct {
	order  []*Conn
	spare  []*Conn // the array runDrains swaps in for order, reused
	queued map[*Conn]bool
}

func (q *drainQueue) add(c *Conn) {
	if c == nil || c.drain == nil || q.queued[c] {
		return
	}
	if q.queued == nil {
		q.queued = make(map[*Conn]bool)
	}
	q.queued[c] = true
	q.order = append(q.order, c)
}

// takeNudged moves writers' nudges into q, in the order they arrived.
func (s *UDPServer) takeNudged(q *drainQueue) {
	s.nudgeMu.Lock()
	nudged := s.nudged
	s.nudged = s.nudgedSpare[:0] // two arrays, swapped: no allocation per turn
	for _, c := range nudged {
		c.nudgedBy.CompareAndSwap(s, nil) // A later write lists the connection again.
	}
	s.nudgeMu.Unlock()
	for _, c := range nudged {
		q.add(c)
	}
	clear(nudged)
	s.nudgedSpare = nudged[:0]
}

// runDrains runs queued drains within one turn's budget, in order. touch
// reports a drain that committed bytes, or changed what waiters observe, as
// activity on its connection; a drain that did neither wakes no one, so a
// parked connection can't re-queue itself and spin the owner. It reports
// whether work remains for another turn.
func (q *drainQueue) runDrains(touch func(*Conn)) bool {
	budget := drainTurnBudget
	order := q.order
	q.order = q.spare[:0] // two arrays, swapped: no allocation per turn
	defer func() {
		clear(order)
		q.spare = order[:0]
	}()
	var unreached []*Conn
	for i, c := range order {
		if budget <= 0 {
			// Still marked queued: they go first next turn, ahead of any
			// connection queued again below.
			unreached = order[i:]
			break
		}
		delete(q.queued, c)
		// A closed connection still runs its drain, once, to release what
		// it has staged; it commits nothing.
		if c.drain == nil {
			continue
		}
		// Account for the application's reads first: they may grant credit
		// or release streams (read_credit.go).
		if c.processReads(time.Now()) {
			touch(c)
		}
		// Cleared first: a parked connection is re-queued by activity only if
		// this drain leaves it parked again.
		c.drainParked = false
		used, more, parked, changed := c.drain(budget)
		budget -= used
		if used > 0 || changed {
			touch(c)
		}
		c.drainParked = parked
		if more {
			q.add(c)
		}
	}
	if len(unreached) != 0 {
		q.order = append(append(make([]*Conn, 0, len(unreached)+len(q.order)), unreached...), q.order...)
	}
	return len(q.order) != 0
}
