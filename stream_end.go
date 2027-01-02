package quic

import (
	"context"
	"sync"
	"time"
)

// streamEnd is how one direction of a stream ended, and the context that
// reports it. The context is made when first asked for: most applications
// never do, and making one for each stream registers it with the connection's
// context and removes it again, under that context's lock.
type streamEnd struct {
	parent context.Context // the connection's; nil for a direction the stream lacks
	mu     sync.Mutex
	cause  error           // set by end before ctx exists
	ctx    context.Context // made by context
	cancel context.CancelCauseFunc
}

// detached is parent without its end, but still reporting its deadline.
type detached struct {
	context.Context
	parent context.Context
}

func (d detached) Deadline() (time.Time, bool) { return d.parent.Deadline() }

// end ends the direction with cause. As with a context, the first end wins,
// the connection's included; end reports whether this one did.
func (e *streamEnd) end(cause error) bool {
	return e.endUnless(nil, cause)
}

// endUnless is end, unless failure, checked under the same lock, has already
// ended the direction: the connection's failure shows before its context ends.
func (e *streamEnd) endUnless(failure func() error, cause error) bool {
	if e.parent == nil {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if failure != nil && failure() != nil {
		return false
	}
	if e.ctx != nil {
		if e.ctx.Err() != nil {
			return false
		}
		e.cancel(cause)
		// The connection can have ended it since the check.
		return cause == nil || context.Cause(e.ctx) == cause
	}
	if e.cause != nil || e.parent.Err() != nil {
		return false
	}
	if cause == nil {
		cause = context.Canceled
	}
	e.cause = cause
	return true
}

// ended returns why the direction ended, or nil while it has not.
func (e *streamEnd) ended() error {
	if e.parent == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ctx != nil {
		return context.Cause(e.ctx)
	}
	if e.cause != nil {
		return e.cause
	}
	return context.Cause(e.parent)
}

// context returns the direction's context, always the same one.
func (e *streamEnd) context() context.Context {
	if e.parent == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ctx == nil {
		parent := e.parent
		if e.cause != nil {
			// It ended before the connection, which may have ended since:
			// its own cause stands.
			parent = detached{context.WithoutCancel(parent), parent}
		}
		e.ctx, e.cancel = context.WithCancelCause(parent)
		if e.cause != nil {
			e.cancel(e.cause)
		}
	}
	return e.ctx
}
