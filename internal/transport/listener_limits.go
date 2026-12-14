package transport

import (
	"sync"
	"sync/atomic"
	"time"
)

// listenerLimits holds the admission limits a listener's endpoints share:
// the route capacity and the stateless-reset rate. Each endpoint has its own
// today; with sharded owners (docs/SHARDING.md) a listener's shards share one,
// so the limits stay listener-wide however connections are spread. It is safe
// for concurrent use.
type listenerLimits struct {
	capacity atomic.Int64 // routes allowed across the sharing routers
	routes   atomic.Int64 // routes registered across the sharing routers

	resetMu     sync.Mutex
	resetWindow time.Time
	resetCount  uint32
}

// resetRateLimit is the number of stateless resets sent per second.
const resetRateLimit = 100

func newListenerLimits(capacity int) *listenerLimits {
	l := &listenerLimits{}
	l.capacity.Store(int64(capacity))
	return l
}

// reserveRoute takes one route of capacity, failing when none is left.
func (l *listenerLimits) reserveRoute() bool {
	for {
		n := l.routes.Load()
		if n >= l.capacity.Load() {
			return false
		}
		if l.routes.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

// releaseRoute returns a route reserveRoute took.
func (l *listenerLimits) releaseRoute() { l.routes.Add(-1) }

// full reports whether no route is left, for admission's early check.
func (l *listenerLimits) full() bool { return l.routes.Load() >= l.capacity.Load() }

// busy reports whether admitting another unvalidated connection would put
// more than half the routes in use (RetryWhenBusy): at most floor(capacity/2)
// connections are admitted without Retry, and a capacity of one always
// retries.
func (l *listenerLimits) busy() bool { return 2*l.routes.Load()+1 >= l.capacity.Load() }

// allowReset reports whether a stateless reset may be sent at now, counting it
// if so: at most resetRateLimit in any window of a second from the first.
func (l *listenerLimits) allowReset(now time.Time) bool {
	l.resetMu.Lock()
	defer l.resetMu.Unlock()
	if !l.resetWindow.IsZero() && now.Before(l.resetWindow.Add(time.Second)) {
		if l.resetCount >= resetRateLimit {
			return false
		}
	} else {
		l.resetWindow, l.resetCount = now, 0
	}
	l.resetCount++
	return true
}
