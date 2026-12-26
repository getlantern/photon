package recovery

import (
	"testing"
	"time"
)

func TestACKChecksECNAfterPacketValidation(t *testing.T) {
	r := tracker(t)
	now := time.Unix(100, 0)
	if err := r.OnSent(Application, Packet{ECN: ECT0, SentAt: now, Bytes: 1200, InFlight: true, AckEliciting: true}); err != nil {
		t.Fatal(err)
	}
	invalid := ack(0, 1)
	invalid.ECN = &[3]uint64{}
	if ev, err := r.OnACK(Application, invalid, now, 0, 0, true); err != ErrACK || ev.ECN.Failed {
		t.Fatal("invalid ACK affected ECN", ev, err)
	}
	valid := ack(0, 0)
	valid.ECN = &[3]uint64{0, 0, 1}
	ev, err := r.OnACK(Application, valid, now.Add(time.Millisecond), 0, 0, true)
	if err != nil || !ev.ECN.Validated || ev.ECN.Failed || ev.ECN.CE != 1 {
		t.Fatal(ev, err)
	}
	ev, err = r.OnACK(Application, valid, now.Add(2*time.Millisecond), 0, 0, true)
	if err != nil || ev.ECN != (ECNFeedbackResult{}) {
		t.Fatal("repeated CE", ev, err)
	}
}

func TestACKBadECNStillAcknowledgesData(t *testing.T) {
	r := tracker(t)
	now := time.Unix(100, 0)
	if err := r.OnSent(Application, Packet{ECN: ECT0, SentAt: now, Bytes: 1200, InFlight: true, AckEliciting: true}); err != nil {
		t.Fatal(err)
	}
	ev, err := r.OnACK(Application, ack(0, 0), now.Add(time.Millisecond), 0, 0, true)
	if err != nil || len(ev.Acked) != 1 || r.BytesInFlight != 0 || !ev.ECN.Failed || ev.ECN.CE != 0 {
		t.Fatal(ev, err)
	}
	if err := r.OnSent(Handshake, Packet{ECN: ECT0, SentAt: now}); err != nil {
		t.Fatal(err)
	}
	frame := ack(0, 0)
	frame.ECN = &[3]uint64{1, 0, 0}
	ev, err = r.OnACK(Handshake, frame, now.Add(time.Millisecond), 0, 0, true)
	if err != nil || ev.ECN.Failed || !ev.ECN.Validated {
		t.Fatal("feedback leaked between spaces", ev, err)
	}
}

func TestACKMigrationPreservesFeedbackBaseline(t *testing.T) {
	r := tracker(t)
	now := time.Unix(100, 0)
	for pn := uint64(0); pn < 2; pn++ {
		if err := r.OnSent(Application, Packet{Number: pn, ECN: ECT0, SentAt: now}); err != nil {
			t.Fatal(err)
		}
		frame := ack(pn, pn)
		frame.ECN = &[3]uint64{0, 0, pn + 1}
		ev, err := r.OnACK(Application, frame, now, 0, 0, true)
		if err != nil || ev.ECN.CE != 1 || ev.ECN.Failed {
			t.Fatal("old CE repeated or valid feedback failed", ev, err)
		}
		r.ResetForPathChange()
	}
	r.Discard(Application)
	if r.spaces[Application].ecnFeedback != (ECNFeedback{}) {
		t.Fatal("discard retained validation")
	}
}

func TestACKOldPathECNIsNotNewPathCongestion(t *testing.T) {
	r := tracker(t)
	r.EnableECN()
	at := time.Unix(100, 0)
	send := func(pn uint64, sent time.Time) {
		t.Helper()
		if err := r.OnSent(Application, Packet{Number: pn, ECN: ECT0, SentAt: sent, Bytes: 1200, InFlight: true, AckEliciting: true}); err != nil {
			t.Fatal(err)
		}
	}
	send(0, at)
	r.ResetForPathChange()
	frame := ack(0, 0)
	frame.ECN = &[3]uint64{0, 0, 1}
	ev, err := r.OnACK(Application, frame, at.Add(time.Millisecond), 0, 0, true)
	if err != nil || ev.ECN.CE != 1 || ev.ECNCongestion {
		t.Fatal("old path CE affected new congestion", ev, err)
	}
	// The new path validates on its own ECT reports, beyond the one the old
	// packet could account for, then its own mark starts a recovery period
	// from its packet's send time.
	send(1, at.Add(2*time.Millisecond))
	send(2, at.Add(2*time.Millisecond))
	frame = ack(1, 2)
	frame.ECN = &[3]uint64{2, 0, 1}
	if _, err := r.OnACK(Application, frame, at.Add(3*time.Millisecond), 0, 0, true); err != nil || r.ECNState() != ECNCapable {
		t.Fatal("new path not validated", err)
	}
	send(3, at.Add(4*time.Millisecond))
	frame = ack(3, 3)
	frame.ECN = &[3]uint64{2, 0, 2}
	ev, err = r.OnACK(Application, frame, at.Add(5*time.Millisecond), 0, 0, true)
	if err != nil || !ev.ECNCongestion || ev.ECNSentAt != at.Add(4*time.Millisecond) {
		t.Fatal("new path CE suppressed", ev, err)
	}
}

func TestACKCEAfterTimestampEviction(t *testing.T) {
	r, _ := NewSent(1)
	r.EnableECN()
	// The path has passed validation; this tests the send time surviving
	// metadata eviction.
	r.ecnPath.state = ECNCapable
	at := time.Unix(100, 0)
	if err := r.OnSent(Application, Packet{Number: 0, ECN: ECT0, SentAt: at}); err != nil {
		t.Fatal(err)
	}
	if err := r.OnSent(Application, Packet{Number: 1, SentAt: at.Add(time.Millisecond)}); err != nil {
		t.Fatal(err)
	}
	frame := ack(0, 0)
	frame.ECN = &[3]uint64{0, 0, 1}
	ev, err := r.OnACK(Application, frame, at.Add(2*time.Millisecond), 0, 0, true)
	if err != nil || len(ev.Acked) != 0 || !ev.ECNCongestion || ev.ECNSentAt != at {
		t.Fatal("marked timestamp was evicted", ev, err)
	}
}

// After a path change, an old packet's CE reported alongside a new packet
// doesn't start a recovery period on the new path, though the ACK's largest
// packet is new.
func TestACKOldPathCEWithNewLargestIsNotCongestion(t *testing.T) {
	r := tracker(t)
	r.EnableECN()
	at := time.Unix(100, 0)
	send := func(pn uint64) {
		t.Helper()
		if err := r.OnSent(Application, Packet{Number: pn, ECN: ECT0, SentAt: at, Bytes: 1200, InFlight: true, AckEliciting: true}); err != nil {
			t.Fatal(err)
		}
	}
	send(0)
	r.ResetForPathChange()
	send(1)
	send(2)
	frame := ack(1, 2)
	frame.ECN = &[3]uint64{2, 0, 0}
	if _, err := r.OnACK(Application, frame, at.Add(time.Millisecond), 0, 0, true); err != nil || r.ECNState() != ECNCapable {
		t.Fatal("new path not validated", err)
	}
	send(3)
	frame = ack(0, 3)
	frame.ECN = &[3]uint64{3, 0, 1}
	ev, err := r.OnACK(Application, frame, at.Add(2*time.Millisecond), 0, 0, true)
	if err != nil || ev.ECNCongestion {
		t.Fatal("the old packet's CE started recovery on the new path", ev, err)
	}
}

// A mark on the path's packet is its congestion even when the same ACK's
// largest number went to another address.
func TestACKDetachedLargestKeepsPathMark(t *testing.T) {
	r := tracker(t)
	r.EnableECN()
	at := time.Unix(100, 0)
	for pn := uint64(0); pn < 2; pn++ {
		if err := r.OnSent(Application, Packet{Number: pn, ECN: ECT0, SentAt: at, Bytes: 1200, InFlight: true, AckEliciting: true}); err != nil {
			t.Fatal(err)
		}
		if pn == 0 {
			frame := ack(0, 0)
			frame.ECN = &[3]uint64{1, 0, 0}
			if _, err := r.OnACK(Application, frame, at.Add(time.Millisecond), 0, 0, true); err != nil || r.ECNState() != ECNCapable {
				t.Fatal("path not validated", err)
			}
		}
		at = at.Add(2 * time.Millisecond)
	}
	if _, err := r.Detach(Application); err != nil {
		t.Fatal(err)
	}
	frame := ack(1, 2)
	frame.ECN = &[3]uint64{1, 0, 1}
	ev, err := r.OnACK(Application, frame, at.Add(time.Millisecond), 0, 0, true)
	if err != nil || !ev.ECNCongestion || ev.ECNSentAt != at.Add(-2*time.Millisecond) {
		t.Fatal("mark lost behind a detached number", ev, err)
	}
}

// Merged detached ranges take in some of the path's own packets. A mark on
// one of those still counts, though nothing else is acknowledged with it.
func TestACKMarkInsideMergedDetachedRange(t *testing.T) {
	r, err := NewSent(100)
	if err != nil {
		t.Fatal(err)
	}
	r.EnableECN()
	at := time.Unix(100, 0)
	send := func() uint64 {
		t.Helper()
		pn := r.spaces[Application].next
		if err := r.OnSent(Application, Packet{Number: pn, ECN: ECT0, SentAt: at, Bytes: 1200, InFlight: true, AckEliciting: true}); err != nil {
			t.Fatal(err)
		}
		return pn
	}
	r.ecnPath.state = ECNCapable
	send() // stays outstanding, so nothing is forgotten
	var inside uint64
	for i := range maxDetachedRanges + 1 {
		if _, err := r.Detach(Application); err != nil {
			t.Fatal(err)
		}
		at = at.Add(time.Millisecond)
		if pn := send(); i == 0 {
			inside = pn
		}
	}
	if !r.spaces[Application].detached.contains(inside) {
		t.Fatal("fixture: not merged")
	}
	frame := ack(inside, inside)
	frame.ECN = &[3]uint64{0, 0, 1}
	ev, err := r.OnACK(Application, frame, at, 0, 0, true)
	if err != nil || !ev.ECNCongestion || ev.ECNSentAt != time.Unix(100, 0).Add(time.Millisecond) {
		t.Fatal("mark missed", ev.ECNCongestion, ev.ECNSentAt, err)
	}
}

// The same for a marked packet whose ledger entry is gone, its marking and
// send time kept aside, whatever else the ACK covers: detached numbers, or an
// older packet still tracked, whose send time would put the mark in an
// earlier recovery period.
func TestACKMarkEvictedInsideMergedDetachedRange(t *testing.T) {
	for _, covered := range [][2]uint64{{2, 2}, {2, 3}, {1, 3}, {0, 3}} {
		r, err := NewSent(100)
		if err != nil {
			t.Fatal(err)
		}
		r.EnableECN()
		r.ecnPath.state = ECNCapable
		s := &r.spaces[Application]
		at := time.Unix(100, 0)
		if err := r.OnSent(Application, Packet{ECN: ECT0, SentAt: at, Bytes: 1200, InFlight: true, AckEliciting: true}); err != nil {
			t.Fatal(err)
		}
		for range 3 {
			if _, err := r.Detach(Application); err != nil {
				t.Fatal(err)
			}
		}
		s.detached = detachedNumbers{{1, 3}}
		s.ecnPending = map[uint64]ecnTransmission{2: {marking: ECT0, sentAt: at.Add(time.Millisecond), currentPath: true}}
		s.ecnDropped.add(2)
		s.ecnSent[0]++
		frame := ack(covered[0], covered[1])
		frame.ECN = &[3]uint64{0, 0, 1}
		if covered[0] == 0 {
			frame.ECN[0] = 1
		}
		ev, err := r.OnACK(Application, frame, at.Add(time.Second), 0, 0, true)
		if err != nil || !ev.ECNCongestion || ev.ECNSentAt != at.Add(time.Millisecond) {
			t.Fatal("mark missed by ACK of", covered, ev.ECNCongestion, ev.ECNSentAt, err)
		}
	}
}

// A detached number can be forgotten, every tracked packet being newer, while
// evidence of an older evicted packet stays. Its mark counts all the same.
func TestACKMarkOutlivesDetachedNumber(t *testing.T) {
	r, err := NewSent(1)
	if err != nil {
		t.Fatal(err)
	}
	r.EnableECN()
	r.ecnPath.state = ECNCapable
	at := time.Unix(100, 0)
	detach := func() {
		t.Helper()
		if _, err := r.Detach(Application); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.OnSent(Application, Packet{Number: 0, ECN: ECT0, SentAt: at}); err != nil {
		t.Fatal(err)
	}
	detach()
	if err := r.OnSent(Application, Packet{Number: 2, SentAt: at.Add(time.Millisecond)}); err != nil {
		t.Fatal(err)
	}
	detach()
	if r.spaces[Application].detached.contains(1) || r.spaces[Application].ledger.get(0) != nil {
		t.Fatal("fixture: nothing forgotten")
	}
	frame := ack(0, 1)
	frame.ECN = &[3]uint64{0, 0, 1}
	ev, err := r.OnACK(Application, frame, at.Add(time.Second), 0, 0, true)
	if err != nil || !ev.ECNCongestion || ev.ECNSentAt != at {
		t.Fatal("mark missed", ev.ECNCongestion, ev.ECNSentAt, err)
	}
}
