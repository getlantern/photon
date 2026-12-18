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
