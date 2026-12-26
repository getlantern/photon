package recovery

import (
	"math/rand/v2"
	"testing"
)

// Making room forgets only the oldest numbers, and the counts between those
// kept stay right.
func TestRejectedNumbersMakeRoom(t *testing.T) {
	const limit = 32
	rng := rand.New(rand.NewPCG(1, 2))
	var s rejectedNumbers
	var all []uint64
	next := uint64(0)
	for range 2000 {
		n := 1 + rng.IntN(limit)
		if !s.makeRoom(n, limit) || s.total+n > limit {
			t.Fatal("no room made", s.total, n)
		}
		next += uint64(rng.IntN(3))
		s.add(next, next+uint64(n)-1)
		for range n {
			all = append(all, next)
			next++
		}
		kept := all[len(all)-s.total:]
		if s.contains(all[0]) != (len(kept) == len(all)) {
			t.Fatal("the oldest not forgotten first")
		}
		for i, pn := range kept {
			if !s.contains(pn) || s.below(pn) != i {
				t.Fatalf("%d: contained %t, %d below, want %d", pn, s.contains(pn), s.below(pn), i)
			}
		}
		all = kept
	}
	if s.makeRoom(limit+1, limit) {
		t.Fatal("room for more than the limit")
	}
}

// Rejections never run out: a peer's address that refuses writes, tried again
// and again, can't leave later ones in flight.
func TestRejectionsKeepWorkingPastCapacity(t *testing.T) {
	r, err := NewSent(8)
	if err != nil {
		t.Fatal(err)
	}
	for pn := range uint64(100) {
		rejected := false
		if pn%2 == 0 {
			if _, err := r.Detach(Application); err != nil {
				t.Fatal(err)
			}
			rejected = r.RejectMigrationProbe(pn)
		} else {
			if err := r.OnSent(Application, Packet{Number: pn, Bytes: 1300, AckEliciting: true, InFlight: true}); err != nil {
				t.Fatal(err)
			}
			rejected = r.CancelSentRange(pn, 1)
		}
		if !rejected || r.BytesInFlight != 0 || !r.spaces[Application].rejected.contains(pn) {
			t.Fatal("rejection refused at", pn)
		}
	}
}
