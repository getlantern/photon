package transport

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The owner runs a connection's prepare hook before each command and each
// wait attempt keyed to it, so they find the streams the application claimed.
func TestPrepareRunsBeforeKeyedOperations(t *testing.T) {
	s := testUDPServer(t)
	ctx := context.Background()
	c := &Conn{}
	var mu sync.Mutex
	var order []string
	note := func(what string) { mu.Lock(); order = append(order, what); mu.Unlock() }
	c.SetPrepare(func() { note("prepare") })
	if err := s.DoConn(ctx, c, func(*ServerEndpoint) error { note("command"); return nil }); err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- s.WaitConn(ctx, c, func(*ServerEndpoint) (bool, error) {
			note("attempt")
			return attempts.Add(1) == 2, nil
		})
	}()
	for attempts.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	// Unkeyed activity re-runs the parked wait.
	if err := s.Do(ctx, func(*ServerEndpoint) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{"prepare", "command", "prepare", "attempt", "prepare", "attempt"}
	if len(order) != len(want) {
		t.Fatal(order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatal(order)
		}
	}
}
