package transport

import (
	"context"
	"errors"
	"sync/atomic"
)

// A parked command is a WaitConn operation that wasn't ready: the owner keeps
// it and runs it again when the activity it waits on happens, replying once it
// completes, instead of handing its goroutine a channel to wait on and
// resubmit after (docs/WAKEUPS.md, phase A). Its goroutine is woken once, by
// the reply.
//
// One atomic state word settles every race between the owner running the
// command and its goroutine giving up; both sides change it only by
// compare-and-swap:
//
//	running -> done            the attempt completed; the owner replies
//	running -> parked          not ready; the owner keeps it
//	running -> cancelRequested the goroutine gave up during an attempt; it
//	                           then waits for the reply the attempt owes
//	cancelRequested -> done    the attempt completed anyway; its result stands
//	cancelRequested -> abandoned  not ready; the owner replies errParkCancelled
//	parked -> running          the owner attempts it again
//	parked -> abandoned        the goroutine gave up between attempts; it lists
//	                           the command so the owner drops it
type parkedCommand struct {
	ctx   context.Context
	conn  *Conn
	run   func(*ServerEndpoint) error // errOperationWouldBlock: not ready
	reply chan serverResult
	state atomic.Int32
	next  *parkedCommand // owner only: the parkedSet list this command is on
}

const (
	parkRunning int32 = iota
	parkParked
	parkCancelRequested
	parkDone
	parkAbandoned
)

// errParkCancelled is the owner's reply to a command whose goroutine gave up
// during an attempt that found it not ready.
var errParkCancelled = errors.New("quic: parked command cancelled")

// parkedSet is the owner's parked commands: keyed to a connection, re-run on
// its activity, or unkeyed, re-run on any activity. Each list is threaded
// through the commands themselves, so parking and taking allocate nothing.
// Owner only.
type parkedSet struct {
	byConn  map[*Conn]*parkedCommand
	unkeyed *parkedCommand
}

func (p *parkedSet) add(pc *parkedCommand) {
	if c := pc.conn; c != nil && !c.closed && c.err == nil {
		if p.byConn == nil {
			p.byConn = make(map[*Conn]*parkedCommand)
		}
		pc.next = p.byConn[c]
		p.byConn[c] = pc
		return
	}
	pc.next = p.unkeyed
	p.unkeyed = pc
}

func (p *parkedSet) has(c *Conn) bool { return p.byConn[c] != nil }

// take detaches c's list; walk it with each command's next, read before the
// command runs again (a re-park relinks it).
func (p *parkedSet) take(c *Conn) *parkedCommand {
	list := p.byConn[c]
	delete(p.byConn, c)
	return list
}

func (p *parkedSet) takeUnkeyed() *parkedCommand {
	list := p.unkeyed
	p.unkeyed = nil
	return list
}

// takeAll detaches every list, joined into one.
func (p *parkedSet) takeAll() *parkedCommand {
	list := p.takeUnkeyed()
	for c := range p.byConn {
		list = join(p.take(c), list)
	}
	return list
}

// join appends list b to list a, walking a. Callers pass the short new list
// as a and the list built so far as b, so joining many lists stays linear.
func join(a, b *parkedCommand) *parkedCommand {
	if a == nil {
		return b
	}
	tail := a
	for tail.next != nil {
		tail = tail.next
	}
	tail.next = b
	return a
}

// remove drops an abandoned command from wherever it is parked.
func (p *parkedSet) remove(pc *parkedCommand) {
	unlink := func(head *parkedCommand) *parkedCommand {
		if head == pc {
			return pc.next
		}
		for x := head; x != nil; x = x.next {
			if x.next == pc {
				x.next = pc.next
				break
			}
		}
		return head
	}
	if head, ok := p.byConn[pc.conn]; ok {
		if head = unlink(head); head == nil {
			delete(p.byConn, pc.conn)
		} else {
			p.byConn[pc.conn] = head
		}
	}
	p.unkeyed = unlink(p.unkeyed)
	pc.next = nil
}

// abandon lists a command its goroutine gave up between attempts and wakes
// the owner to drop it, so an idle connection doesn't keep it.
func (s *UDPServer) abandon(pc *parkedCommand) {
	s.nudgeMu.Lock()
	s.abandoned = append(s.abandoned, pc)
	s.nudgeMu.Unlock()
	select {
	case s.nudge <- struct{}{}:
	default:
	}
}

func (s *UDPServer) takeAbandoned() []*parkedCommand {
	s.nudgeMu.Lock()
	defer s.nudgeMu.Unlock()
	list := s.abandoned
	s.abandoned = nil
	return list
}

// awaitReply waits for the reply an attempt owes pc's goroutine.
func (s *UDPServer) awaitReply(pc *parkedCommand) error {
	select {
	case r := <-pc.reply:
		if errors.Is(r.err, errParkCancelled) {
			return pc.ctx.Err()
		}
		return r.err
	case <-s.done:
		// An owner that replied and then stopped: its reply wins.
		select {
		case r := <-pc.reply:
			if errors.Is(r.err, errParkCancelled) {
				return pc.ctx.Err()
			}
			return r.err
		default:
			return ErrEndpointClosed
		}
	}
}

// cancelParked gives up on pc after its context ended, settling the race with
// the owner through pc's state: it returns at once if the command was
// parked, and otherwise waits for the reply the owner owes.
func (s *UDPServer) cancelParked(pc *parkedCommand) error {
	for {
		switch pc.state.Load() {
		case parkParked:
			if pc.state.CompareAndSwap(parkParked, parkAbandoned) {
				s.abandon(pc)
				return pc.ctx.Err()
			}
		case parkRunning:
			if pc.state.CompareAndSwap(parkRunning, parkCancelRequested) {
				return s.awaitReply(pc)
			}
		default: // done, or abandoned by the owner: a reply is owed
			return s.awaitReply(pc)
		}
	}
}

// len counts the parked commands. Owner only; for tests.
func (p *parkedSet) len() int {
	n := 0
	for pc := p.unkeyed; pc != nil; pc = pc.next {
		n++
	}
	for _, head := range p.byConn {
		for pc := head; pc != nil; pc = pc.next {
			n++
		}
	}
	return n
}
