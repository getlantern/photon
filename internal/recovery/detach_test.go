package recovery

import (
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

// Only the latest maxDetached numbers are remembered, they survive the resets
// that keep packet-number continuity, and a sent range holding one can't be
// cancelled.
func TestDetachedNumbersBoundedAndKept(t *testing.T) {
	r, send, _ := skipSender(t)
	var want []uint64
	for pn := uint64(0); pn < 2*(maxDetached+1); pn += 2 {
		send(pn)
		if _, err := r.Detach(Application); err != nil {
			t.Fatal(err)
		}
		want = append(want, pn+1)
	}
	want = want[len(want)-maxDetached:]
	if got := r.spaces[Application].detached; !slices.Equal(got, want) {
		t.Fatal("remembered", got, "want", want)
	}
	r.ResetForPathChange()
	r.ResetForRetry()
	if got := r.spaces[Application].detached; !slices.Equal(got, want) {
		t.Fatal("reset forgot detached numbers", got)
	}
	r2, send2, _ := skipSender(t)
	send2(0)
	if _, err := r2.Detach(Application); err != nil {
		t.Fatal(err)
	}
	send2(2)
	if r2.CancelSentRange(0, 3) {
		t.Fatal("cancelled a range holding a detached number")
	}
}
