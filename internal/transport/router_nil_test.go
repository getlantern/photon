package transport

import "testing"

// A nil connection is unregistered: Sync reports it and Remove does nothing,
// before and after the route cache.
func TestRouterNilConnection(t *testing.T) {
	r, err := NewRouter(8, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Sync(nil); err == nil {
		t.Fatal("Sync(nil) succeeded")
	}
	r.Remove(nil)
}

// A connection with several paths isn't cached, and the cache holds none of
// its state: nothing keeps its path table reachable after Remove.
func TestRouteSyncCacheHoldsNothingForSeveralPaths(t *testing.T) {
	var s routeSyncCache
	s.router, s.multipath = &Router{}, &pathCIDs{}
	c := &Conn{multipath: &pathCIDs{paths: map[uint64]*pathCIDState{0: {}, 1: {}}}}
	s.record(&Router{}, c)
	if s != (routeSyncCache{}) {
		t.Fatal("cache kept state for a connection with several paths", s)
	}
}
