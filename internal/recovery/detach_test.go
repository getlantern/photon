package recovery

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// A detached number may be acknowledged, alone or across a range, without
// error; recovery has no record of it, so the ACK neither reports it nor
// takes an RTT sample from it.
func TestDetachedPacketACK(t *testing.T) {
	r, send, now := skipSender(t)
	send(0)
	if pn, err := r.Detach(Application); err != nil || pn != 1 {
		t.Fatal("detach", pn, err)
	}
	send(2)
	if err := r.OnSent(Application, Packet{Number: 1, SentAt: now, Bytes: 1200, AckEliciting: true, InFlight: true}); err == nil {
		t.Fatal("sent a detached number")
	}
	if r.BytesInFlight != 2400 {
		t.Fatal("detached number in flight", r.BytesInFlight)
	}
	events, err := r.OnACK(Application, ranges([2]uint64{1, 1}), now.Add(50*time.Millisecond), 0, 0, true)
	if err != nil || len(events.Acked) != 0 || r.RTT.Latest != 0 {
		t.Fatal("ACK of the detached number alone", events.Acked, r.RTT.Latest, err)
	}
	// Again, as a peer repeats ranges: still nothing.
	events, err = r.OnACK(Application, ranges([2]uint64{0, 2}), now.Add(60*time.Millisecond), 0, 0, true)
	if err != nil || len(events.Acked) != 2 {
		t.Fatal("ACK across the detached number", events.Acked, err)
	}
	if _, err := r.Detach(Initial); err == nil {
		t.Fatal("detached outside the application space")
	}
}

// A detached number between a packet and the largest acknowledged one is not
// a packet the path sent after it, so it doesn't count toward packet-threshold
// loss: the path's packets decide.
func TestPacketThresholdExcludesDetached(t *testing.T) {
	r, send, now := skipSender(t)
	send(0)
	for range 2 {
		if _, err := r.Detach(Application); err != nil {
			t.Fatal(err)
		}
	}
	send(3)
	events, err := r.OnACK(Application, ranges([2]uint64{1, 3}), now, 0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(events.Lost) != 0 {
		t.Fatal("lost with one packet of the path sent after it", events.Lost)
	}
	send(4)
	send(5)
	events, err = r.OnACK(Application, ranges([2]uint64{1, 5}), now, 0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(events.Lost) != 1 || events.Lost[0].Number != 0 {
		t.Fatal("not lost with three packets of the path sent after it", events.Lost)
	}
}

// Detached numbers are remembered while a tracked packet is older, whatever
// their count, survive the resets that keep packet-number continuity, and a
// sent range holding one can't be cancelled. Those older than every tracked
// packet are forgotten: they can no longer affect one.
func TestDetachedNumbersKeptWhileRelevant(t *testing.T) {
	r, send, now := skipSender(t)
	send(0)
	var want detachedNumbers
	for pn := uint64(1); pn < 12; pn += 2 {
		if _, err := r.Detach(Application); err != nil {
			t.Fatal(err)
		}
		want = append(want, detachedRange{pn, pn})
		send(pn + 1)
	}
	if got := r.spaces[Application].detached; !slices.Equal(got, want) {
		t.Fatal("remembered", got, "want", want)
	}
	// An ACK of only the first, long-detached, number judges nothing.
	events, err := r.OnACK(Application, ranges([2]uint64{1, 1}), now.Add(time.Second), 0, 0, true)
	if _, _, armed := r.LossTime(); err != nil || len(events.Lost) != 0 || armed {
		t.Fatal("a detached number judged the path's packet", events.Lost, armed)
	}
	r.ResetForRetry()
	if got := r.spaces[Application].detached; !slices.Equal(got, want) {
		t.Fatal("reset forgot detached numbers", got)
	}
	r2, send2, now2 := skipSender(t)
	send2(0)
	if _, err := r2.Detach(Application); err != nil {
		t.Fatal(err)
	}
	send2(2)
	if r2.CancelSentRange(0, 3) {
		t.Fatal("cancelled a range holding a detached number")
	}
	// Once every packet older than it is settled, it's forgotten.
	if _, err := r2.OnACK(Application, ranges([2]uint64{0, 2}), now2, 0, 0, true); err != nil {
		t.Fatal(err)
	}
	send2(3)
	if _, err := r2.Detach(Application); err != nil {
		t.Fatal(err)
	}
	if got := r2.spaces[Application].detached; !slices.Equal(got, detachedNumbers{{4, 4}}) {
		t.Fatal("kept a detached number older than every tracked packet", got)
	}
}

// A detached number acknowledged as the largest isn't the path's largest
// acknowledged packet: the path's own packets, by count and by time, decide
// what is lost. An ACK of only a detached number declares nothing.
func TestDetachedLargestAckedDecidesNothing(t *testing.T) {
	r, send, now := skipSender(t)
	send(0)
	if _, err := r.Detach(Application); err != nil {
		t.Fatal(err)
	}
	later := now.Add(time.Second)
	events, err := r.OnACK(Application, ranges([2]uint64{1, 1}), later, 0, 0, true)
	if _, _, armed := r.LossTime(); err != nil || len(events.Lost) != 0 || armed {
		t.Fatal("an ACK of only the detached number judged the path's packet", events.Lost, armed)
	}
	send(2)
	send(3)
	if _, err := r.Detach(Application); err != nil {
		t.Fatal(err)
	}
	events, err = r.OnACK(Application, ranges([2]uint64{3, 4}), now, 0, 0, true)
	if err != nil || len(events.Lost) != 0 {
		t.Fatal("lost with two packets of the path sent after it", events.Lost)
	}
}

// Past the bound on ranges, a detached number still counts for nothing: not
// acknowledged alone, nor between a packet and the largest acknowledged one.
func TestManyDetachedNumbersDecideNothing(t *testing.T) {
	r, send, now := skipSender(t)
	send(0)
	pn := uint64(1)
	for range maxDetachedRanges + 8 {
		if _, err := r.Detach(Application); err != nil {
			t.Fatal(err)
		}
		send(pn + 1)
		pn += 2
	}
	if n := len(r.spaces[Application].detached); n != maxDetachedRanges {
		t.Fatal("ranges kept", n)
	}
	for _, detached := range []uint64{1, 3, pn - 2} {
		events, err := r.OnACK(Application, ranges([2]uint64{detached, detached}), now, 0, 0, true)
		if _, _, armed := r.LossTime(); err != nil || len(events.Lost) != 0 || armed {
			t.Fatal("detached number", detached, "judged the path's packets", events.Lost, armed, err)
		}
	}
	// Two later packets of the path, with detached numbers around them.
	events, err := r.OnACK(Application, ranges([2]uint64{1, 4}), now, 0, 0, true)
	if err != nil || len(events.Lost) != 0 {
		t.Fatal("lost with two packets of the path sent after it", events.Lost, err)
	}
	// A late verdict is still reached.
	events, err = r.OnACK(Application, ranges([2]uint64{1, pn - 1}), now, 0, 0, true)
	if err != nil || len(events.Lost) != 1 || events.Lost[0].Number != 0 {
		t.Fatal("lost", events.Lost, err)
	}
}

// Against a plain set of numbers, within the bound.
func TestDetachedNumbersMatchSet(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 300 {
		var d detachedNumbers
		set := map[uint64]bool{}
		for pn := uint64(1); pn < 40; pn++ {
			if rng.IntN(2) == 0 {
				d.add(pn)
				set[pn] = true
				if rng.IntN(5) == 0 {
					if !d.removeLast(pn) || d.removeLast(pn) {
						t.Fatal("take back", pn)
					}
					delete(set, pn)
				}
			}
		}
		for lo := range uint64(42) {
			if d.contains(lo) != set[lo] {
				t.Fatal("contains", lo, d)
			}
			for hi := lo; hi < 42; hi++ {
				var n uint64
				for pn := lo + 1; pn < hi; pn++ {
					if set[pn] {
						n++
					}
				}
				if got := d.between(lo, hi); got != n {
					t.Fatal("between", lo, hi, got, n, d)
				}
				var want uint64
				found := false
				for pn := hi; pn+1 > lo && !found; pn-- {
					if !set[pn] {
						want, found = pn, true
					}
					if pn == 0 {
						break
					}
				}
				if got, ok := (&packetSpace{detached: d}).largestPathAcked(ranges([2]uint64{lo, hi})); ok != found || got != want {
					t.Fatal("largest acknowledged of", lo, hi, got, ok, "want", want, found, d)
				}
			}
		}
	}
}

// Merged ranges take in the skipped and rejected numbers between them, which
// then count twice. The gap must stop at zero, not wrap around to a loss.
func TestMergedDetachedOverlapOthers(t *testing.T) {
	r, send, now := skipSender(t)
	send(0)
	detach := func() uint64 {
		pn, err := r.Detach(Application)
		if err != nil {
			t.Fatal(err)
		}
		return pn
	}
	for i := range maxDetachedRanges + 8 {
		detach()
		if i < maxSkipped {
			if _, err := r.Skip(Application); err != nil {
				t.Fatal(err)
			}
		} else if !r.RejectMigrationProbe(detach()) {
			t.Fatal("probe not rejected")
		}
	}
	last := r.spaces[Application].next
	send(last)
	events, err := r.OnACK(Application, ranges([2]uint64{last, last}), now, 0, 0, true)
	if err != nil || len(events.Lost) != 0 {
		t.Fatal("lost with one packet of the path sent after it", events.Lost, err)
	}
}
