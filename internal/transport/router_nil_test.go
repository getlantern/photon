package transport

import "testing"

// A nil connection is never registered: Sync reports it and Remove does
// nothing, on a plain router and on one with a reset-token index.
func TestRouterNilConnection(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		r, err := NewRouter(8, 4)
		if err != nil {
			t.Fatal(err)
		}
		if indexed {
			r.resetIndex = newResetTokenIndexKey([32]byte{1})
		}
		if err := r.Sync(nil); err == nil {
			t.Fatal("Sync(nil) succeeded, indexed:", indexed)
		}
		r.Remove(nil)
	}
}

// record caches a connection only when its path set is base-mode path zero
// (only()); otherwise the route-sync cache keeps no reference to it.
func TestRouteSyncCacheHoldsNothingForSeveralPaths(t *testing.T) {
	var s routeSyncCache
	s.router, s.multipath = &Router{}, &pathCIDs{}
	c := &Conn{multipath: &pathCIDs{paths: map[uint64]*pathCIDState{0: {}, 1: {}}}}
	s.record(&Router{}, c)
	if s != (routeSyncCache{}) {
		t.Fatal("cache kept state for a connection it doesn't cache", s)
	}
}
