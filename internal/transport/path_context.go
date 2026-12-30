package transport

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var errPathValidationFailed = errors.New("quic: path validation failed")

// PathAbandonedError is why a path ended when the application didn't close it.
type PathAbandonedError struct {
	// Remote is set if the peer abandoned the path.
	Remote bool
	// ErrorCode is the PATH_ABANDON error code (RFC 10069 section 4.2.1)
	// received from the peer, or sent to it.
	ErrorCode uint64
	// Err is the local failure, such as a network that became unreachable. It
	// is nil if Remote is set.
	Err error
}

func (e *PathAbandonedError) Error() string {
	if e.Remote {
		return fmt.Sprintf("quic: path abandoned by the peer (error %#x)", e.ErrorCode)
	}
	return fmt.Sprintf("quic: path abandoned: %v", e.Err)
}

func (e *PathAbandonedError) Unwrap() error { return e.Err }

// pathContexts holds the contexts handed out for a connection's paths, and why
// each path that ended did. The owner ends paths, and any goroutine asks.
type pathContexts struct {
	mu    sync.Mutex
	paths map[uint64]*pathContext
}

type pathContext struct {
	ctx    context.Context // nil until asked for
	cancel context.CancelCauseFunc
	cause  error // nil while the path lasts
}

// at returns id's entry, adding it if needed. The caller holds mu.
func (p *pathContexts) at(id uint64) *pathContext {
	entry := p.paths[id]
	if entry == nil {
		if p.paths == nil {
			p.paths = make(map[uint64]*pathContext)
		}
		entry = new(pathContext)
		p.paths[id] = entry
	}
	return entry
}

// PathContext returns a context, derived from the connection's, that ends when
// path id is abandoned. It reports false for a path that never had an address.
// It is safe outside the owner goroutine.
func (c *Conn) PathContext(connection context.Context, id uint64) (context.Context, bool) {
	if _, _, ok := c.CurrentPathAddresses(id); !ok {
		return nil, false
	}
	c.pathContexts.mu.Lock()
	defer c.pathContexts.mu.Unlock()
	entry := c.pathContexts.at(id)
	if entry.ctx == nil {
		if entry.cause != nil {
			// The connection may have ended since, for another reason.
			connection = context.WithoutCancel(connection)
		}
		entry.ctx, entry.cancel = context.WithCancelCause(connection)
		if entry.cause != nil {
			entry.cancel(entry.cause)
		}
	}
	return entry.ctx, true
}

// endPath ends id's context with cause, unless it has ended. The owner calls it
// once id is abandoned and the connection carries on.
func (c *Conn) endPath(id uint64, cause error) {
	c.pathContexts.mu.Lock()
	entry := c.pathContexts.at(id)
	if entry.cause != nil {
		c.pathContexts.mu.Unlock()
		return
	}
	entry.cause = cause
	cancel := entry.cancel
	c.pathContexts.mu.Unlock()
	if cancel != nil {
		cancel(cause)
	}
}
