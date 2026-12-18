package quic

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A peer opening many streams makes no more prepared state than the bound
// until the application takes some: the highest ID's frame makes every lower
// stream acceptable at once.
func TestAcceptQueuePreparesAtMostTheBound(t *testing.T) {
	c, s := readPair(t, &Config{MaxIncomingStreams: 200})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var last *Stream
	for range 100 {
		st, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		last = st
	}
	if _, err := last.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	q := &s.accepts[0]
	deadline := time.Now().Add(2 * time.Second)
	for {
		q.mu.Lock()
		n := len(q.prepared)
		q.mu.Unlock()
		if n == maxPreparedAccepts {
			break
		}
		if n > maxPreparedAccepts || time.Now().After(deadline) {
			t.Fatalf("%d streams prepared, want %d", n, maxPreparedAccepts)
		}
		time.Sleep(5 * time.Millisecond)
	}
	for i := range 100 {
		st, err := s.AcceptStream(ctx)
		if err != nil {
			t.Fatal(i, err)
		}
		if st.StreamID() != StreamID(4*i) {
			t.Fatalf("accepted stream %d, want %d", st.StreamID(), 4*i)
		}
	}
}

// A cancelled context ends a waiting AcceptStream with its error, and the
// connection's end ends one with the connection's cause.
func TestAcceptQueueWaitEnds(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.AcceptStream(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("waiting accept ended with", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.AcceptUniStream(context.Background())
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	c.CloseWithError(9, "bye")
	select {
	case err := <-done:
		var app *ApplicationError
		if !errors.As(err, &app) || app.ErrorCode != 9 {
			t.Fatal("accept ended with", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the connection's end didn't end a waiting accept")
	}
}
