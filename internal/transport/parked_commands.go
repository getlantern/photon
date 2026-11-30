package transport

import (
	"context"
	"errors"
	"sync"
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
	ctx     context.Context
	conn    *Conn
	fn      func(*ServerEndpoint) (ready bool, err error)
	reply   chan serverResult
	state   atomic.Int32
	next    *parkedCommand // owner only: the parkedSet list this command is on
	unkeyed bool           // owner only: last parked on the unkeyed list
}

const (
	parkRunning int32 = iota
	parkParked
	parkCancelRequested
	parkDone
	parkAbandoned
)

// run attempts the command: errOperationWouldBlock when it isn't ready.
func (pc *parkedCommand) run(e *ServerEndpoint) error {
	ready, err := pc.fn(e)
	if err != nil {
		return err
	}
	if !ready {
		return errOperationWouldBlock
	}
	return nil
}

// parkedCommands recycles commands, with their reply channels. Only a command
// whose goroutine received its reply directly goes back: the owner is done
// with it. One its goroutine gave up on may still be on the owner's lists, so
// it is left to the GC.
var parkedCommands = sync.Pool{New: func() any { return &parkedCommand{reply: make(chan serverResult, 1)} }}

func newParkedCommand(ctx context.Context, c *Conn, fn func(*ServerEndpoint) (bool, error)) *parkedCommand {
	pc := parkedCommands.Get().(*parkedCommand)
	pc.ctx, pc.conn, pc.fn = ctx, c, fn
	return pc
}

// recycle returns a command the owner no longer holds, its reply channel
// empty, to the pool.
func (pc *parkedCommand) recycle() {
	pc.ctx, pc.conn, pc.fn, pc.next, pc.unkeyed = nil, nil, nil, nil, false
	pc.state.Store(parkRunning)
	parkedCommands.Put(pc)
}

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
		pc.next, pc.unkeyed = p.byConn[c], false
		p.byConn[c] = pc
		return
	}
	pc.next, pc.unkeyed = p.unkeyed, true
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

// prune drops abandoned commands from the lists abandoned ones were parked
// on, walking each affected list once however many it drops.
func (p *parkedSet) prune(abandoned []*parkedCommand) {
	keep := func(head *parkedCommand) *parkedCommand {
		var first, last *parkedCommand
		for pc := head; pc != nil; {
			next := pc.next
			pc.next = nil
			if pc.state.Load() != parkAbandoned {
				if last == nil {
					first = pc
				} else {
					last.next = pc
				}
				last = pc
			}
			pc = next
		}
		return first
	}
	unkeyed := false
	var conns map[*Conn]struct{}
	for _, pc := range abandoned {
		if pc.unkeyed {
			unkeyed = true
			continue
		}
		if conns == nil {
			conns = make(map[*Conn]struct{})
		}
		conns[pc.conn] = struct{}{}
	}
	if unkeyed {
		p.unkeyed = keep(p.unkeyed)
	}
	for c := range conns {
		if head, ok := p.byConn[c]; ok {
			if head = keep(head); head == nil {
				delete(p.byConn, c)
			} else {
				p.byConn[c] = head
			}
		}
	}
}

// abandon lists a command its goroutine gave up between attempts and wakes
// the owner to drop it, so an idle connection doesn't keep it.
func (s *UDPServer) abandon(pc *parkedCommand) {
	s.nudgeMu.Lock()
	if !s.parkStopped { // a stopped owner keeps nothing to drop
		s.abandoned = append(s.abandoned, pc)
	}
	s.nudgeMu.Unlock()
	select {
	case s.nudge <- struct{}{}:
	default:
	}
}

// stopParking releases every parked command once the owner has stopped, so
// a retained UDPServer holds no callbacks or buffers, and refuses later
// abandonments. The commands' goroutines return through done.
func (s *UDPServer) stopParking() {
	s.nudgeMu.Lock()
	s.parkStopped = true
	s.abandoned = nil
	s.nudgeMu.Unlock()
	s.parked = parkedSet{}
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
