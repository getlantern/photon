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

// Numbers no longer remembered as rejected still aren't packets sent after an
// older one: three that were decide it is lost, not those.
func TestForgottenRejectionsDecideNoLoss(t *testing.T) {
	for _, apart := range []bool{false, true} { // rejections in one run, or with packets between
		r, err := NewSent(8)
		if err != nil {
			t.Fatal(err)
		}
		s, at := &r.spaces[Application], time.Unix(100, 0)
		send := func() uint64 {
			sendTest(t, r, Packet{SentAt: at, Bytes: 1200, AckEliciting: true, InFlight: true})
			return s.next - 1
		}
		send()
		for i := range 30 {
			if !r.CancelSentRange(send(), 1) {
				t.Fatal("not cancelled")
			}
			if apart && i == 10 {
				send()
			}
		}
		if s.rejected.contains(1) || !s.rejected.forgotten.contains(1) {
			t.Fatal("fixture: nothing forgotten")
		}
		last := send()
		if ev, err := r.OnACK(Application, ack(last, last), at.Add(time.Millisecond), 0, 0, true); err != nil || len(ev.Lost) != 0 {
			t.Fatal("lost with at most two later packets", ev.Lost, err)
		}
		send()
		last = send()
		if ev, err := r.OnACK(Application, ack(last-1, last), at.Add(time.Millisecond), 0, 0, true); err != nil || len(ev.Lost) == 0 || ev.Lost[0].Number != 0 {
			t.Fatal("not lost with three later packets", ev.Lost, err)
		}
		if ev, err := r.OnACK(Application, ack(1, 1), at.Add(time.Millisecond), 0, 0, true); err != nil || len(ev.Acked) != 0 {
			t.Fatal("ACK of a forgotten number", err)
		}
		// With nothing older tracked they go.
		r.DetectLoss(Application, at.Add(time.Hour))
		for range 20 {
			number, err := r.Detach(Application)
			if err != nil || !r.RejectMigrationProbe(number) {
				t.Fatal("probe not rejected", err)
			}
		}
		if s.ledger.len() != 0 || len(s.rejected.forgotten) != 0 {
			t.Fatal("forgotten ranges kept", s.ledger.len(), s.rejected.forgotten)
		}
	}
}

// Ranges recorded out of order hold every number, once.
func TestDetachedAddRange(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for range 500 {
		var d detachedNumbers
		set := map[uint64]bool{}
		for range 12 {
			lo := rng.Uint64N(100)
			hi := lo + rng.Uint64N(6)
			d.addRange(lo, hi)
			for pn := lo; pn <= hi; pn++ {
				set[pn] = true
			}
		}
		for pn := range set {
			if !d.contains(pn) {
				t.Fatal("lost", pn, d)
			}
		}
		for i := range d {
			if d[i].lo > d[i].hi || i > 0 && d[i].lo <= d[i-1].hi+1 {
				t.Fatal("not ascending and apart", d)
			}
		}
	}
}

// Finding the newest ack-eliciting packet walks tracked packets, not the
// numbers between them, and leaves the ledger whole.
func TestLedgerNewestEliciting(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	const limit = 64
	for range 300 {
		var l packetLedger
		tracked := map[uint64]bool{} // number to ack-eliciting
		pn := uint64(0)
		for range 200 {
			switch {
			case rng.IntN(20) == 0:
				pn += 1 << 40 // far too many numbers to walk
			case rng.IntN(3) == 0:
				pn += rng.Uint64N(limit)
			}
			p := Packet{Number: pn, AckEliciting: rng.IntN(2) == 0}
			l.add(&p, limit)
			tracked[pn] = p.AckEliciting
			pn++
			for n := range tracked {
				if rng.IntN(4) == 0 {
					l.remove(n)
					delete(tracked, n)
				}
			}
			want, found := uint64(0), false
			for n, eliciting := range tracked {
				if eliciting && (!found || n > want) {
					want, found = n, true
				}
			}
			if s := l.newestEliciting(); (s != nil) != found || found && s.packet.Number != want {
				t.Fatal("newest", s, "want", want, found)
			}
			n := 0
			for at, ok := l.first(); ok; at, ok = l.after(at) {
				if eliciting, there := tracked[at]; !there || l.get(at) == nil || l.get(at).packet.AckEliciting != eliciting {
					t.Fatal("ledger changed at", at)
				}
				n++
			}
			if n != len(tracked) || l.len() != n {
				t.Fatal("holds", n, "want", len(tracked))
			}
		}
	}
}

// An ACK of a number no longer remembered as rejected is accepted, but as no
// later packet of the path's: it judges none, by count or by time.
func TestForgottenRejectionACKedJudgesNothing(t *testing.T) {
	for _, late := range []time.Duration{time.Millisecond, time.Hour} {
		r, err := NewSent(8)
		if err != nil {
			t.Fatal(err)
		}
		at := time.Unix(100, 0)
		for range 3 {
			sendTest(t, r, Packet{SentAt: at, Bytes: 1200, AckEliciting: true, InFlight: true})
		}
		for pn := uint64(3); pn < 33; pn++ {
			sendTest(t, r, Packet{SentAt: at, Bytes: 1200, AckEliciting: true, InFlight: true})
			if !r.CancelSentRange(pn, 1) {
				t.Fatal("not cancelled")
			}
		}
		s := &r.spaces[Application]
		top := s.rejected.forgotten[len(s.rejected.forgotten)-1].hi
		for _, smallest := range []uint64{top, 3} {
			ev, err := r.OnACK(Application, ack(smallest, top), at.Add(late), 0, 0, true)
			if _, _, armed := r.LossTime(); err != nil || len(ev.Lost) != 0 || armed || s.hasAck {
				t.Fatal("after", late, "ACK of", smallest, top, "lost", ev.Lost, armed, err)
			}
		}
		// With a packet that left below them, that one judges.
		if ev, err := r.OnACK(Application, ack(2, top), at.Add(late), 0, 0, true); err != nil || s.largestAcked != 2 || len(ev.Acked) != 1 {
			t.Fatal("largest acknowledged", s.largestAcked, ev.Acked, err)
		}
	}
}

// Feedback that fails ECN after a marking was refused stands, even if the
// write then fails unmarked too.
func TestECNFailureOutlivesRejection(t *testing.T) {
	r, err := NewSent(32)
	if err != nil {
		t.Fatal(err)
	}
	r.EnableECN()
	at := time.Unix(100, 0)
	for range 2 {
		sendTest(t, r, Packet{SentAt: at, Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0})
	}
	r.ecnPath.state = ECNCapable
	if !r.WithdrawECNRange(1, 1, true) {
		t.Fatal("fixture: marking not rejected")
	}
	// A marked packet acknowledged with no counts at all.
	if ev, err := r.OnACK(Application, ack(0, 0), at.Add(time.Millisecond), 0, 0, true); err != nil || !ev.ECN.Failed {
		t.Fatal("fixture: feedback didn't fail", ev.ECN, err)
	}
	if !r.CancelSentRange(1, 1) || r.ECNState() != ECNFailed {
		t.Fatal("marking again after failed feedback", r.ECNState())
	}
}

// The PTO runs from the newest packet that left, also when that one is no
// longer in flight: acknowledged, or declared lost.
func TestCancelDatesPTOByDepartedPacket(t *testing.T) {
	at := time.Unix(100, 0)
	send := func(r *Sent, n int) {
		for i := range n {
			sendTest(t, r, Packet{SentAt: at.Add(time.Duration(i) * time.Second), Bytes: 1200, AckEliciting: true, InFlight: true})
		}
	}
	newSent := func() *Sent {
		r, err := NewSent(32)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := newSent()
	send(r, 5)
	s := &r.spaces[Application]
	if ev, err := r.OnACK(Application, ack(1, 1), at.Add(5*time.Second), 0, 0, true); err != nil || len(ev.Acked) != 1 {
		t.Fatal(err)
	}
	// Packets 2 to 4 never left: whatever order they are cancelled in, what is
	// left is 1, acknowledged, though 0 may still be in flight.
	for _, pn := range []uint64{2, 4, 3} {
		if !r.CancelSentRange(pn, 1) {
			t.Fatal("not cancelled", pn)
		}
	}
	if want := at.Add(time.Second); !s.lastEliciting.Equal(want) || !s.previousEliciting.Equal(want) {
		t.Fatal("PTO dated by", s.lastEliciting.Sub(at), "not by the acknowledged packet")
	}
	r = newSent()
	send(r, 3)
	s = &r.spaces[Application]
	r.remove(s, &s.ledger.get(1).packet) // as when lost
	if !r.CancelSentRange(2, 1) || !s.lastEliciting.Equal(at.Add(time.Second)) {
		t.Fatal("PTO dated by", s.lastEliciting.Sub(at), "not by the lost packet")
	}
}
