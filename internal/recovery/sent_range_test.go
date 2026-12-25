package recovery

import (
	"errors"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// A range a pipelined write rejected after newer packets were built is
// cancelled alone: its packets leave the ledger, bytes in flight, ECN
// accounting and history, and become unacknowledgeable, while the packets
// before and after it, and the timestamps the newer ones set, stand.
func TestCancelSentRangeBelowNewerPackets(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	at := time.Unix(1000, 0)
	for i := range 10 {
		sendTest(t, r, Packet{SentAt: at.Add(time.Duration(i) * time.Millisecond), Bytes: 1400, AckEliciting: true, InFlight: true, ECN: ECT0})
	}
	s := &r.spaces[Application]
	last, previous := s.lastEliciting, s.previousEliciting
	inFlight, history := r.BytesInFlight, r.history.order.Len()
	if !r.CancelSentRange(3, 4) { // 3..6, with 7..9 built after
		t.Fatal("refused")
	}
	if r.BytesInFlight != inFlight-4*1400 || s.ledger.len() != 6 || r.history.order.Len() != history-4 || s.lastEliciting != last || s.previousEliciting != previous {
		t.Fatal("accounting after the cancel:", r.BytesInFlight, s.ledger.len(), r.history.order.Len())
	}
	for pn := uint64(0); pn < 10; pn++ {
		cancelled := pn >= 3 && pn <= 6
		if (s.ledger.get(pn) == nil) != cancelled || s.rejected.contains(pn) != cancelled {
			t.Fatal("packet", pn, "cancelled", cancelled, "but in the ledger", s.ledger.get(pn) != nil)
		}
		if _, marked := s.ecnGet(pn); marked == cancelled {
			t.Fatal("packet", pn, "ECN evidence")
		}
	}
	if s.ecnSent[ECT0.index()] != 6 {
		t.Fatal("ECT(0) sent", s.ecnSent)
	}
	if _, err := r.OnACK(Application, ack(5, 5), at.Add(time.Second), 0, 0, true); !errors.Is(err, ErrACK) {
		t.Fatal("an ACK of a cancelled packet was accepted:", err)
	}
	ev, err := r.OnACK(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 7, Largest: 9}, {Smallest: 0, Largest: 2}}}, at.Add(time.Second), 0, 0, true)
	if err != nil || len(ev.Acked) != 6 || len(ev.Lost) != 0 || r.BytesInFlight != 0 {
		t.Fatal("ACK of the rest:", len(ev.Acked), len(ev.Lost), r.BytesInFlight, err)
	}
}

// A range that runs past the space's packets or holds an MTU probe is
// refused by both operations, and nothing changes.
func TestSentRangeRefuses(t *testing.T) {
	at := time.Unix(1000, 0)
	for _, tc := range []struct {
		name    string
		first   uint64
		n       int
		probeAt int
	}{
		{name: "empty", first: 2, n: 0, probeAt: -1},
		{name: "past the newest", first: 4, n: 3, probeAt: -1},
		{name: "an MTU probe", first: 1, n: 3, probeAt: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := NewSent(64)
			for i := range 5 {
				p := Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true}
				if i == tc.probeAt {
					p.MTUProbe = true
				}
				sendTest(t, r, p)
			}
			before := snapshotSent(r)
			if r.CancelSentRange(tc.first, tc.n) || r.WithdrawECNRange(tc.first, tc.n, true) {
				t.Fatal("accepted")
			}
			if got := snapshotSent(r); got != before {
				t.Fatal("a refusal changed state")
			}
		})
	}
}

// A cancel overlapping numbers already rejected, or holding a skipped
// number, would count a number twice in the reordering gap: it's refused,
// and nothing changes.
func TestCancelSentRangeRefusesDoubleCounting(t *testing.T) {
	at := time.Unix(1000, 0)
	large := Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true}
	t.Run("already rejected", func(t *testing.T) {
		r, _ := NewSent(64)
		for range 5 {
			sendTest(t, r, large)
		}
		if !r.CancelSentRange(1, 2) {
			t.Fatal("refused")
		}
		before := snapshotSent(r)
		if r.CancelSentRange(2, 2) || snapshotSent(r) != before {
			t.Fatal("an overlapping cancel was accepted or changed state")
		}
	})
	t.Run("a skipped number", func(t *testing.T) {
		r, _ := NewSent(64)
		sendTest(t, r, large)
		if _, err := r.Skip(Application); err != nil {
			t.Fatal(err)
		}
		sendTest(t, r, large)
		before := snapshotSent(r)
		if r.CancelSentRange(0, 3) || snapshotSent(r) != before {
			t.Fatal("a cancel over a skipped number was accepted or changed state")
		}
	})
}

// The backstop: a range part of which has already left the ledger, one
// packet acknowledged and one declared lost, is still cancelled. Every
// number becomes unacknowledgeable, and only the packets still tracked
// leave bytes in flight; withdrawing the range's marking passes over those
// without evidence and fails ECN all the same.
func TestSentRangePartlyRetired(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	at := time.Unix(1000, 0)
	for range 8 {
		sendTest(t, r, Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true, ECN: ECT0})
	}
	// Acknowledge 3 only: 0 is declared lost, three packets behind.
	ev, err := r.OnACK(Application, ack(3, 3), at.Add(time.Millisecond), 0, 0, true)
	if err != nil || len(ev.Acked) != 1 || len(ev.Lost) != 1 {
		t.Fatal("setup:", len(ev.Acked), len(ev.Lost), err)
	}
	s := &r.spaces[Application]
	if !r.WithdrawECNRange(0, 6, true) || r.ecnPath.state != ECNFailed {
		t.Fatal("withdrawal over retired packets refused or left ECN on")
	}
	inFlight := r.BytesInFlight
	if !r.CancelSentRange(0, 6) {
		t.Fatal("cancel over retired packets refused")
	}
	if r.BytesInFlight != inFlight-4*1400 {
		t.Fatal("bytes in flight", r.BytesInFlight, "want", inFlight-4*1400)
	}
	for pn := uint64(0); pn < 6; pn++ {
		if !s.rejected.contains(pn) || s.ledger.get(pn) != nil {
			t.Fatal("packet", pn, "not cancelled")
		}
	}
	if _, err := r.OnACK(Application, ack(1, 1), at.Add(time.Second), 0, 0, true); !errors.Is(err, ErrACK) {
		t.Fatal("an ACK of a cancelled number was accepted:", err)
	}
}

// Withdrawing a range's ECN marking below newer packets clears only that
// range: its packets stay in flight, unmarked, the newer ones keep theirs,
// and ECN fails on the path.
func TestWithdrawECNRangeBelowNewerPackets(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	at := time.Unix(1000, 0)
	for range 6 {
		sendTest(t, r, Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true, ECN: ECT0})
	}
	inFlight := r.BytesInFlight
	if !r.WithdrawECNRange(1, 2, true) {
		t.Fatal("refused")
	}
	s := &r.spaces[Application]
	for pn := uint64(0); pn < 6; pn++ {
		withdrawn := pn == 1 || pn == 2
		p, _ := s.ledger.packet(pn)
		if (p.ECN == NotECT) != withdrawn {
			t.Fatal("packet", pn, "marking", p.ECN)
		}
		if _, ok := s.ecnGet(pn); ok == withdrawn {
			t.Fatal("packet", pn, "evidence")
		}
	}
	if r.BytesInFlight != inFlight || s.ecnSent[ECT0.index()] != 4 || r.ecnPath.state != ECNFailed {
		t.Fatal("after the withdrawal:", r.BytesInFlight, s.ecnSent, r.ecnPath.state)
	}
}

// The rejected set is bounded like the ledger: a cancel that would take it
// past capacity forgets the oldest numbers, and one longer than capacity is
// refused, changing nothing.
func TestCancelSentRangeRespectsCapacity(t *testing.T) {
	r, _ := NewSent(3)
	at := time.Unix(1000, 0)
	for range 3 {
		sendTest(t, r, Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true})
	}
	if !r.CancelSentRange(0, 2) {
		t.Fatal("refused within capacity")
	}
	sendTest(t, r, Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true})
	if s := &r.spaces[Application]; !r.CancelSentRange(2, 2) || s.rejected.total != 3 || s.rejected.contains(0) || !s.rejected.contains(1) {
		t.Fatal("no room made for a cancel")
	}
	for range 4 {
		sendTest(t, r, Packet{SentAt: at, Bytes: 100})
	}
	before := snapshotSent(r)
	if r.CancelSentRange(4, 4) {
		t.Fatal("cancelled more than the rejected set's capacity")
	}
	if snapshotSent(r) != before {
		t.Fatal("a refusal changed state")
	}
}

// Cancelling a packet already declared lost removes what loss left behind:
// its ECN evidence and its lost history record, so it counts neither in ECN
// totals nor toward persistent congestion.
func TestCancelSentRangeClearsALostPacketsRecords(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	at := time.Unix(1000, 0)
	for range 6 {
		sendTest(t, r, Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true, ECN: ECT0})
	}
	// Acknowledge 4: 0 and 1 are declared lost, three packets behind.
	ev, err := r.OnACK(Application, ack(4, 4), at.Add(time.Millisecond), 0, 0, true)
	if err != nil || len(ev.Lost) != 2 {
		t.Fatal("setup:", len(ev.Lost), err)
	}
	s := &r.spaces[Application]
	if _, kept := s.ecnGet(0); !kept || r.history.lookup(transmissionID{Application, 0}) == nil || !setHas(&r.history.lostSet[Application], 0) {
		t.Fatal("setup: a lost packet's records weren't kept")
	}
	ect0 := s.ecnSent[ECT0.index()]
	if !r.CancelSentRange(0, 2) {
		t.Fatal("refused")
	}
	for pn := uint64(0); pn < 2; pn++ {
		if _, kept := s.ecnGet(pn); kept || setHas(&s.ecnLost, pn) {
			t.Fatal("packet", pn, "kept its ECN evidence")
		}
		if r.history.lookup(transmissionID{Application, pn}) != nil || setHas(&r.history.lostSet[Application], pn) {
			t.Fatal("packet", pn, "kept its lost history record")
		}
	}
	if s.ecnSent[ECT0.index()] != ect0-2 {
		t.Fatal("ECT(0) sent", s.ecnSent[ECT0.index()], "want", ect0-2)
	}
}

// setHas reports whether set holds pn.
func setHas(set *numberSet, pn uint64) bool {
	found := false
	set.covered(ack(pn, pn), func(n uint64) bool {
		found = found || n == pn
		return true
	})
	return found
}

// A rejection from before a path change withdraws its marks though the
// change made their evidence old-path: they leave the sent counts and the
// old-path allowance, other old-path marks stay for late feedback, and the
// new path's ECN state is untouched.
func TestWithdrawECNRangeAcrossAPathChange(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	at := time.Unix(1000, 0)
	for range 6 {
		sendTest(t, r, Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true, ECN: ECT0})
	}
	r.ResetForPathChange()
	s := &r.spaces[Application]
	state, old := r.ecnPath.state, s.ecnOld
	if old != 6 {
		t.Fatal("setup: old-path allowance", old)
	}
	if !r.WithdrawECNRange(1, 2, false) {
		t.Fatal("refused")
	}
	for pn := uint64(0); pn < 6; pn++ {
		withdrawn := pn == 1 || pn == 2
		if _, ok := s.ecnGet(pn); ok == withdrawn {
			t.Fatal("packet", pn, "evidence kept:", ok)
		}
	}
	if s.ecnSent[ECT0.index()] != 4 || s.ecnOld != 4 || s.ecnLost.Len() != 4 || r.ecnPath.state != state {
		t.Fatal("after the stale withdrawal:", s.ecnSent, s.ecnOld, s.ecnLost.Len(), r.ecnPath.state, "was", state)
	}
}

// Cancelling a range from before a path change takes its marks out of the
// old-path allowance too: they never left, so no report accounts for them,
// and the new path's own feedback isn't held back for them.
func TestCancelSentRangeAcrossAPathChange(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	at := time.Unix(1000, 0)
	for range 6 {
		sendTest(t, r, Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true, ECN: ECT0})
	}
	r.ResetForPathChange()
	s := &r.spaces[Application]
	if s.ecnOld != 6 {
		t.Fatal("setup: old-path allowance", s.ecnOld)
	}
	if !r.CancelSentRange(1, 2) {
		t.Fatal("refused")
	}
	if s.ecnSent[ECT0.index()] != 4 || s.ecnOld != 4 {
		t.Fatal("after cancelling:", s.ecnSent, s.ecnOld)
	}
}
