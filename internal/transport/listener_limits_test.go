package transport

import (
	"errors"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// routeConn returns a connection whose routing identity is distinct per name;
// testPair alone reuses one fixture CID.
func routeConn(t *testing.T, name string) *Conn {
	c, _ := testPair(t, wire.Version1)
	c.config.LocalCID = []byte(name)
	c.localIDs = newLocalIDs(c.config.LocalCID)
	return c
}

func TestSharedLimitsBoundRoutersTogether(t *testing.T) {
	limits := newListenerLimits(2)
	a, b := newRouterWithLimits(8, limits), newRouterWithLimits(8, limits)
	peer := netip.MustParseAddrPort("192.0.2.1:443")
	first, second, third := routeConn(t, "route001"), routeConn(t, "route002"), routeConn(t, "route003")
	if err := a.Add(first, peer); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(second, peer); err != nil {
		t.Fatal(err)
	}
	if !limits.full() {
		t.Fatal("two routes across two routers did not fill a shared capacity of two")
	}
	if err := a.Add(third, peer); !errors.Is(err, ErrRouterCapacity) {
		t.Fatal("router admitted past the shared capacity", err)
	}
	if len(a.entries) != 1 {
		t.Fatal("capacity failure registered a route")
	}
	b.Remove(second)
	b.Remove(second) // A second removal must not release another route.
	if limits.routes.Load() != 1 {
		t.Fatal("removal released the wrong number of routes", limits.routes.Load())
	}
	if err := a.Add(third, peer); err != nil {
		t.Fatal("route freed by another router not reusable", err)
	}
}

func TestRouterAddFailureReleasesRoute(t *testing.T) {
	r, _ := NewRouter(4, 1) // testPair issues 8-byte IDs, which this router rejects.
	c, _ := testPair(t, wire.Version1)
	if err := r.Add(c, netip.MustParseAddrPort("192.0.2.1:443")); err == nil || errors.Is(err, ErrRouterCapacity) {
		t.Fatal("inconsistent CID length admitted", err)
	}
	if r.limits.routes.Load() != 0 {
		t.Fatal("failed Add kept its reserved route")
	}
	if err := r.Add(c, netip.MustParseAddrPort("192.0.2.1:443")); errors.Is(err, ErrRouterCapacity) {
		t.Fatal("leaked reservation exhausted capacity")
	}
	// A routing-identity collision fails in Sync, after the reservation.
	shared, _ := NewRouter(8, 2)
	peer := netip.MustParseAddrPort("192.0.2.1:443")
	if err := shared.Add(routeConn(t, "route001"), peer); err != nil {
		t.Fatal(err)
	}
	if err := shared.Add(routeConn(t, "route001"), peer); err == nil || errors.Is(err, ErrRouterCapacity) {
		t.Fatal("colliding routing identity admitted", err)
	}
	if shared.limits.routes.Load() != 1 {
		t.Fatal("collision kept its reserved route", shared.limits.routes.Load())
	}
}

func TestRouterCapacityChangeKeepsRoutes(t *testing.T) {
	r, _ := NewRouter(8, 2)
	peer := netip.MustParseAddrPort("192.0.2.1:443")
	a, b, c := routeConn(t, "route001"), routeConn(t, "route002"), routeConn(t, "route003")
	for _, conn := range []*Conn{a, b} {
		if err := r.Add(conn, peer); err != nil {
			t.Fatal(err)
		}
	}
	r.setCapacity(1)
	if r.capacity() != 1 || len(r.entries) != 2 {
		t.Fatal("reducing capacity dropped live routes")
	}
	r.Remove(a)
	if err := r.Add(c, peer); !errors.Is(err, ErrRouterCapacity) {
		t.Fatal("admitted while still at the reduced capacity", err)
	}
	r.Remove(b)
	if err := r.Add(c, peer); err != nil {
		t.Fatal("admission did not resume below the reduced capacity", err)
	}
}

func TestListenerLimitsConcurrentReservations(t *testing.T) {
	// More callers than slots contend in each round, and every winner holds its
	// route until all callers have tried, so oversubscription would show as more
	// than capacity successes.
	const capacity, workers, rounds = 8, 32, 200
	l := newListenerLimits(capacity)
	for round := range rounds {
		var attempted, done sync.WaitGroup
		attempted.Add(workers)
		done.Add(workers)
		start := make(chan struct{})
		release := make(chan struct{})
		var successes atomic.Int64
		for range workers {
			go func() {
				defer done.Done()
				<-start
				ok := l.reserveRoute()
				if ok {
					successes.Add(1)
				}
				attempted.Done()
				<-release
				if ok {
					l.releaseRoute()
				}
			}()
		}
		close(start)
		attempted.Wait()
		if n := successes.Load(); n != capacity || l.routes.Load() != capacity {
			t.Fatalf("round %d: %d of %d callers admitted against capacity %d (count %d)", round, n, workers, capacity, l.routes.Load())
		}
		close(release)
		done.Wait()
		if l.routes.Load() != 0 {
			t.Fatalf("round %d: %d routes leaked", round, l.routes.Load())
		}
	}
}

func TestListenerLimitsResetRate(t *testing.T) {
	l := newListenerLimits(1)
	start := time.Unix(1000, 0)
	var wg sync.WaitGroup
	var allowed sync.Map
	for worker := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := 0
			for range resetRateLimit {
				if l.allowReset(start) {
					n++
				}
			}
			allowed.Store(worker, n)
		}()
	}
	wg.Wait()
	total := 0
	allowed.Range(func(_, n any) bool { total += n.(int); return true })
	if total != resetRateLimit {
		t.Fatal("shared reset budget not enforced across callers", total)
	}
	if l.allowReset(start.Add(999 * time.Millisecond)) {
		t.Fatal("reset allowed inside an exhausted window")
	}
	if !l.allowReset(start.Add(time.Second)) {
		t.Fatal("reset window did not renew after a second")
	}
}
