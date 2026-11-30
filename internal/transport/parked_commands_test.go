package transport

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// parkedCount reads the owner's parked commands, once the owner has had a turn
// to drop any its goroutines abandoned. It reads them with a command that
// isn't activity, which would itself run, and so drop, abandoned commands.
func parkedCount(t *testing.T, s *UDPServer, want int) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); ; {
		var n int
		if _, err := s.invoke(context.Background(), func(*ServerEndpoint) error { n = s.parked.len(); return nil }, false); err != nil {
			t.Fatal(err)
		}
		if n == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("parked commands", n, "want", want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A command parked, run again on activity and parked again can still be
// cancelled with no further activity, and leaves nothing parked.
func TestParkedCommandCancelAfterReparking(t *testing.T) {
	s := testUDPServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	var runs atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- s.Wait(ctx, func(*ServerEndpoint) (bool, error) { runs.Add(1); return false, nil })
	}()
	for runs.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	if err := s.Do(context.Background(), func(*ServerEndpoint) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if runs.Load() != 2 {
		t.Fatal("activity did not run the parked command again", runs.Load())
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelling a re-parked command waited for activity")
	}
	parkedCount(t, s, 0)
}

// Repeated timeouts on a wait that nothing will ever wake leave no command
// parked: abandoned commands are dropped without activity on their key.
func TestTimedOutWaitsLeaveNothingParked(t *testing.T) {
	s := testUDPServer(t)
	for range 50 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		err := s.Wait(ctx, func(*ServerEndpoint) (bool, error) { return false, nil })
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	}
	parkedCount(t, s, 0)
}

// Cancellation during an attempt: an attempt that completes returns its
// result although the context has ended; one that isn't ready returns the
// cancellation and parks nothing. The attempt itself ends the context, so
// the goroutine finds the command running.
func TestCancelDuringAttempt(t *testing.T) {
	for _, completes := range []bool{true, false} {
		s := testUDPServer(t)
		ctx, cancel := context.WithCancel(context.Background())
		var runs atomic.Int32
		done := make(chan error, 1)
		go func() {
			done <- s.Wait(ctx, func(*ServerEndpoint) (bool, error) {
				if runs.Add(1) == 1 {
					return false, nil
				}
				cancel()
				time.Sleep(20 * time.Millisecond) // let the goroutine see it running
				return completes, nil
			})
		}()
		for runs.Load() == 0 {
			time.Sleep(time.Millisecond)
		}
		if err := s.Do(context.Background(), func(*ServerEndpoint) error { return nil }); err != nil {
			t.Fatal(err)
		}
		err := <-done
		if completes && err != nil {
			t.Fatal("a completed attempt's result was lost to cancellation", err)
		}
		if !completes && !errors.Is(err, context.Canceled) {
			t.Fatal("an attempt that wasn't ready, cancelled meanwhile", err)
		}
		parkedCount(t, s, 0)
	}
}

// Joining many short lists onto a long one walks only the short ones, so a
// broadcast over many connections' parked commands stays linear.
func TestTakeAllIsLinear(t *testing.T) {
	var p parkedSet
	const n = 20000
	for range n {
		p.add(&parkedCommand{conn: &Conn{}})
	}
	start := time.Now()
	list := p.takeAll()
	elapsed := time.Since(start)
	count := 0
	for pc := list; pc != nil; pc = pc.next {
		count++
	}
	if count != n || p.len() != 0 {
		t.Fatal("takeAll", count, p.len())
	}
	// Quadratic joining is about 2*10^8 steps here, linear 2*10^4.
	if elapsed > 500*time.Millisecond {
		t.Fatal("takeAll took", elapsed)
	}
}

// Pruning a batch of abandoned commands walks each affected list once: 20,000
// abandoned in registration order on one connection take linear time, and
// the commands still parked, keyed and unkeyed, stay.
func TestPruneAbandonedIsLinear(t *testing.T) {
	var p parkedSet
	c := &Conn{}
	const n = 20000
	var abandoned []*parkedCommand
	for i := range n {
		pc := &parkedCommand{conn: c}
		p.add(pc)
		if i%2 == 0 {
			pc.state.Store(parkAbandoned)
			abandoned = append(abandoned, pc)
		}
	}
	survivor := &parkedCommand{}
	p.add(survivor) // unkeyed
	gone := &parkedCommand{}
	p.add(gone)
	gone.state.Store(parkAbandoned)
	abandoned = append(abandoned, gone)
	start := time.Now()
	p.prune(abandoned)
	elapsed := time.Since(start)
	if p.len() != n/2+1 || p.unkeyed != survivor || survivor.next != nil {
		t.Fatal("prune kept", p.len(), "want", n/2+1)
	}
	for pc := p.byConn[c]; pc != nil; pc = pc.next {
		if pc.state.Load() == parkAbandoned {
			t.Fatal("an abandoned command stayed parked")
		}
	}
	if elapsed > 500*time.Millisecond {
		t.Fatal("prune took", elapsed)
	}
}

// A stopped owner releases its parked commands, and refuses abandonments
// after its last turn, so a retained UDPServer holds none.
func TestStoppedOwnerReleasesParked(t *testing.T) {
	s := testUDPServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var runs atomic.Int32
	done := make(chan error, 1)
	go func() { done <- s.Wait(ctx, func(*ServerEndpoint) (bool, error) { runs.Add(1); return false, nil }) }()
	for runs.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrEndpointClosed) {
		t.Fatal(err)
	}
	<-s.Done()
	if s.parked.len() != 0 {
		t.Fatal("a stopped owner kept parked commands", s.parked.len())
	}
	s.abandon(&parkedCommand{})
	s.nudgeMu.Lock()
	n := len(s.abandoned)
	s.nudgeMu.Unlock()
	if n != 0 {
		t.Fatal("a stopped owner accepted an abandoned command")
	}
}

// A wait that completes at once reuses its command and reply channel: the
// caller's function is its only allocation, and the test builds that once.
func TestReadyWaitReusesItsCommand(t *testing.T) {
	s := testUDPServer(t)
	ctx := context.Background()
	ready := func(*ServerEndpoint) (bool, error) { return true, nil }
	// The race detector's sync.Pool drops Puts at random, so under -race a
	// reused command still allocates now and then: measured at 0 or 1 per
	// wait with reuse, and 3 without it.
	limit := 0.0
	if raceEnabled {
		limit = 2
	}
	if err := s.Wait(ctx, ready); err != nil {
		t.Fatal(err)
	}
	if allocations := testing.AllocsPerRun(100, func() {
		if err := s.Wait(ctx, ready); err != nil {
			t.Fatal(err)
		}
	}); allocations > limit {
		t.Fatal("a ready wait allocated", allocations)
	}
}
