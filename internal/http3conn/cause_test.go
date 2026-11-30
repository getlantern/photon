package http3conn

import (
	"context"
	"errors"
	"testing"
)

// A descendant cancelled after an ancestor ended, before cancellation has
// reached it, reports that ancestor's cause, not its own; the first ancestor
// that has ended wins.
func TestAncestorCauseFirst(t *testing.T) {
	shutdown, closed := errors.New("server stopped"), errors.New("connection closed")
	parent, stop := context.WithCancelCause(context.Background())
	// A child the parent's cancellation hasn't reached yet: derived from
	// another context, so the test controls when it ends.
	child, cancel := context.WithCancelCause(context.Background())
	near, stopNear := context.WithCancelCause(context.Background())
	defer stopNear(nil)
	cancel = ancestorCauseFirst(cancel, parent, near)
	stop(shutdown)
	cancel(closed)
	if got := context.Cause(child); !errors.Is(got, shutdown) {
		t.Fatal("cause", got)
	}
	// Before the parent ends, the descendant's own cause stands.
	parent, stop = context.WithCancelCause(context.Background())
	defer stop(nil)
	child, cancel = context.WithCancelCause(context.Background())
	ancestorCauseFirst(cancel, parent)(closed)
	if got := context.Cause(child); !errors.Is(got, closed) {
		t.Fatal("cause", got)
	}
}
