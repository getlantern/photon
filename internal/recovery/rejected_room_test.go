package recovery

import (
	"math/rand/v2"
	"testing"
	"time"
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

// A packet that never left doesn't put off the PTO of those that did.
func TestCancelledPacketLeavesPTO(t *testing.T) {
	at := time.Unix(100, 0)
	for _, n := range []int{1, 3} {
		r, err := NewSent(32)
		if err != nil {
			t.Fatal(err)
		}
		sendTest(t, r, Packet{SentAt: at, Bytes: 1200, AckEliciting: true, InFlight: true})
		sendTest(t, r, Packet{SentAt: at.Add(time.Millisecond), Bytes: 40})
		for range n {
			sendTest(t, r, Packet{SentAt: at.Add(time.Second), Bytes: 1200, AckEliciting: true, InFlight: true})
		}
		if !r.CancelSentRange(2, n) || r.spaces[Application].lastEliciting != at {
			t.Fatal(n, "cancelled, PTO from", r.spaces[Application].lastEliciting)
		}
		// With a newer packet that left, it runs from that one.
		sendTest(t, r, Packet{SentAt: at.Add(2 * time.Second), Bytes: 1200, AckEliciting: true, InFlight: true})
		sendTest(t, r, Packet{SentAt: at.Add(3 * time.Second), Bytes: 1200, AckEliciting: true, InFlight: true})
		if !r.CancelSentRange(uint64(2+n), 1) || r.spaces[Application].lastEliciting != at.Add(3*time.Second) {
			t.Fatal("PTO moved off a packet that left", r.spaces[Application].lastEliciting)
		}
	}
}

// A write refused both marked and unmarked says nothing about the marking.
func TestWriteRefusedUnmarkedTooKeepsECN(t *testing.T) {
	for _, state := range []ECNPathState{ECNTesting, ECNUnknown, ECNCapable} {
		for _, reset := range []bool{false, true} {
			r, err := NewSent(32)
			if err != nil {
				t.Fatal(err)
			}
			r.EnableECN()
			sendTest(t, r, Packet{SentAt: time.Unix(100, 0), Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0})
			sendTest(t, r, Packet{SentAt: time.Unix(100, 0), Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0})
			r.ecnPath.state = state
			if state == ECNUnknown {
				r.ecnPath.expired = true
			}
			if !r.RejectECNMarking(Application, 1) || r.ECNState() != ECNFailed {
				t.Fatal("fixture: marking not rejected")
			}
			want, probes := state, 1
			if state == ECNCapable {
				probes = r.ecnPath.count // a proven path's probes no longer matter
			}
			if reset {
				r.ResetForPathChange()
				if r.ECNState() != ECNFailed {
					t.Fatal("fixture: a path change forgot the rejection")
				}
				want, probes = ECNTesting, 0
			}
			if !r.CancelSentRange(1, 1) || r.ECNState() != want || r.ecnPath.count != probes {
				t.Fatal("from", state, "reset", reset, "got", r.ECNState(), r.ecnPath.count)
			}
			// A rejection whose packet then left stands.
			sendTest(t, r, Packet{SentAt: time.Unix(101, 0), Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0})
			sendTest(t, r, Packet{SentAt: time.Unix(101, 0), Bytes: 1200, AckEliciting: true, InFlight: true})
			r.ecnPath.state = ECNCapable
			if n := r.spaces[Application].next; !r.WithdrawECNRange(n-2, 1, true) || !r.CancelSentRange(n-1, 1) || r.ECNState() != ECNFailed {
				t.Fatal("another packet's failure undid it", r.ECNState())
			}
		}
	}
}
