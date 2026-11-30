package http3

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestServerContextLifetimeBinding(t *testing.T) {
	for _, which := range []string{"owner", "callback", "already-owner"} {
		t.Run(which, func(t *testing.T) {
			type key struct{}
			base, stopBase := context.WithCancelCause(context.Background())
			defer stopBase(context.Canceled)
			selected, stopSelected := context.WithCancelCause(context.WithValue(context.Background(), key{}, "custom"))
			defer stopSelected(context.Canceled)
			cause := errors.New("selected cause")
			if which == "already-owner" {
				stopBase(cause)
			}
			ctx, cleanup, _ := bindServerContext(base, selected)
			defer cleanup()
			if ctx.Value(key{}) != "custom" {
				t.Fatal("values lost")
			}
			if which == "owner" {
				stopBase(cause)
			} else if which == "callback" {
				stopSelected(cause)
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
				t.Fatal("cancellation detached")
			}
			if !errors.Is(context.Cause(ctx), cause) {
				t.Fatal(context.Cause(ctx))
			}
		})
	}
}

func TestServerContextSelectedDeadline(t *testing.T) {
	cause := errors.New("callback deadline")
	deadline := time.Now().Add(20 * time.Millisecond)
	selected, stop := context.WithDeadlineCause(context.Background(), deadline, cause)
	defer stop()
	ctx, cleanup, _ := bindServerContext(context.Background(), selected)
	defer cleanup()
	if got, ok := ctx.Deadline(); !ok || !got.Equal(deadline) {
		t.Fatal("callback deadline lost", got, ok)
	}
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("callback deadline ignored")
	}
	if !errors.Is(context.Cause(ctx), cause) {
		t.Fatal(context.Cause(ctx))
	}
}

// end ends a bound context at once with its cause: the server's shutdown ends
// it before closing the connection, rather than waiting for the AfterFunc
// that carries the base's cancellation, which can run after the close.
func TestServerContextEndIsImmediate(t *testing.T) {
	base, stopBase := context.WithCancelCause(context.Background())
	defer stopBase(context.Canceled)
	ctx, cleanup, end := bindServerContext(base, context.Background())
	defer cleanup()
	shutdown := errors.New("server stopped")
	end(shutdown)
	if ctx.Err() == nil {
		t.Fatal("end left the context live")
	}
	if !errors.Is(context.Cause(ctx), shutdown) {
		t.Fatal(context.Cause(ctx))
	}
	// Once base has ended, its cause wins over end's: Close after the
	// serving context was cancelled keeps that cancellation's cause.
	base, stopBase = context.WithCancelCause(context.Background())
	ctx, cleanup2, end := bindServerContext(base, context.Background())
	defer cleanup2()
	original := errors.New("serving context cancelled")
	stopBase(original)
	end(shutdown)
	if !errors.Is(context.Cause(ctx), original) {
		t.Fatal("end replaced the base's cause:", context.Cause(ctx))
	}
}
