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
		if _, marked := s.ecnPending[pn]; marked == cancelled {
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

// A range that isn't wholly in the ledger, or holds an MTU probe, or runs
// past the space's packets, is refused, and nothing changes.
func TestCancelSentRangeRefuses(t *testing.T) {
	at := time.Unix(1000, 0)
	for _, tc := range []struct {
		name     string
		first    uint64
		n        int
		probeAt  int
		acked    uint64
		hasAcked bool
	}{
		{name: "empty", first: 2, n: 0, probeAt: -1},
		{name: "past the newest", first: 4, n: 3, probeAt: -1},
		{name: "an MTU probe", first: 1, n: 3, probeAt: 2},
		{name: "one acknowledged", first: 1, n: 3, probeAt: -1, acked: 2, hasAcked: true},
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
			if tc.hasAcked {
				if _, err := r.OnACK(Application, ack(tc.acked, tc.acked), at.Add(time.Millisecond), 0, 0, true); err != nil {
					t.Fatal(err)
				}
			}
			before := snapshotSent(r)
			if r.CancelSentRange(tc.first, tc.n) || r.WithdrawECNRange(tc.first, tc.n) {
				t.Fatal("accepted")
			}
			if got := snapshotSent(r); got != before {
				t.Fatal("a refusal changed state")
			}
		})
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
	if !r.WithdrawECNRange(1, 2) {
		t.Fatal("refused")
	}
	s := &r.spaces[Application]
	for pn := uint64(0); pn < 6; pn++ {
		withdrawn := pn == 1 || pn == 2
		p, _ := s.ledger.packet(pn)
		if (p.ECN == NotECT) != withdrawn {
			t.Fatal("packet", pn, "marking", p.ECN)
		}
		if _, ok := s.ecnPending[pn]; ok == withdrawn {
			t.Fatal("packet", pn, "evidence")
		}
	}
	if r.BytesInFlight != inFlight || s.ecnSent[ECT0.index()] != 4 || r.ecnPath.state != ECNFailed {
		t.Fatal("after the withdrawal:", r.BytesInFlight, s.ecnSent, r.ecnPath.state)
	}
}

// The rejected set is bounded like the ledger: a cancel that would take it
// past capacity is refused, changing nothing.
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
	before := snapshotSent(r)
	if r.CancelSentRange(2, 2) {
		t.Fatal("cancelled past the rejected set's capacity")
	}
	if snapshotSent(r) != before {
		t.Fatal("a refusal changed state")
	}
}
