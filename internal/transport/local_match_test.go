package transport

import "testing"

// A retired connection ID stops matching at once, though it was the last
// match: the cached match is forgotten with the write.
func TestLocalMatchForgetsRetiredID(t *testing.T) {
	a, b := []byte{1, 1, 1, 1}, []byte{2, 2, 2, 2}
	l := &localIDs{active: map[uint64]peerID{0: {cid: a}, 1: {cid: b}}, sent: map[uint64]bool{0: true, 1: true}, length: 4, issued: true, highest: 1, ids: newCIDRegistry(a)}
	if seq, ok := l.match(a); !ok || seq != 0 {
		t.Fatal("no match", seq, ok)
	}
	if seq, ok := l.match(a); !ok || seq != 0 || !l.matchValid {
		t.Fatal("match not cached", seq, ok)
	}
	if _, err := l.retire(0, b); err != nil {
		t.Fatal(err)
	}
	if _, ok := l.match(a); ok {
		t.Fatal("a retired connection ID still matched")
	}
	if seq, ok := l.match(b); !ok || seq != 1 {
		t.Fatal("the remaining ID didn't match", seq, ok)
	}
}
