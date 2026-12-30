package recovery

import (
	"testing"
	"time"
)

func TestPTOBackoffAndProgress(t *testing.T) {
	r := tracker(t)
	start := time.Unix(1000, 0)
	var timer Timer
	state := TimerState{PeerValidated: true}
	sent(t, r, Initial, 0, start, true, true)
	timer.Arm(r, start, state)
	due := start.Add(999 * time.Millisecond)
	if timer.Deadline() != due {
		t.Fatal(timer.Deadline())
	}
	if _, ok := timer.Expire(r, due.Add(-time.Nanosecond)); ok {
		t.Fatal("early timeout")
	}
	ev, ok := timer.Expire(r, due)
	if !ok || !ev.Probe || ev.Space != Initial || len(ev.Lost) != 0 || r.BytesInFlight != 1200 || timer.Backoff() != 1 {
		t.Fatal(ev, ok, timer.Backoff())
	}
	if _, ok := timer.Expire(r, due); ok {
		t.Fatal("timer fired twice")
	}
	sent(t, r, Initial, 1, due, true, true)
	timer.Arm(r, due, state)
	if timer.Deadline() != due.Add(1998*time.Millisecond) {
		t.Fatal("no exponential backoff", timer.Deadline())
	}
	timer.Progress(Events{}, true)
	if timer.Backoff() != 1 {
		t.Fatal("duplicate ACK resets PTO")
	}
	acked, err := r.OnACK(Initial, ack(1, 1), due.Add(100*time.Millisecond), 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	timer.Progress(acked, false)
	if timer.Backoff() != 1 {
		t.Fatal("unvalidated peer resets PTO")
	}
	timer.Progress(acked, true)
	if timer.Backoff() != 0 {
		t.Fatal("progress did not reset PTO")
	}
}

func TestPTOSpaceSelection(t *testing.T) {
	start := time.Unix(1000, 0)
	r := tracker(t)
	var timer Timer
	sent(t, r, Application, 0, start, true, true)
	state := TimerState{PeerValidated: true, MaxACKDelay: 25 * time.Millisecond}
	timer.Arm(r, start, state)
	if !timer.Deadline().IsZero() {
		t.Fatal("application PTO before confirmation")
	}
	state.Confirmed = true
	timer.Arm(r, start, state)
	if timer.Deadline() != start.Add(1024*time.Millisecond) {
		t.Fatal("missing max ACK delay")
	}
	sent(t, r, Handshake, 0, start.Add(10*time.Millisecond), true, true)
	timer.Arm(r, start, state)
	if timer.space != Handshake || timer.Deadline() != start.Add(1009*time.Millisecond) {
		t.Fatal("wrong space", timer)
	}
	// The last ack-eliciting send remains the PTO origin even when that packet
	// is acknowledged and an older transmission remains outstanding.
	sent(t, r, Handshake, 1, start.Add(20*time.Millisecond), true, true)
	r.remove(&r.spaces[Handshake], &r.spaces[Handshake].ledger.get(1).packet)
	timer.Arm(r, start, state)
	if timer.Deadline() != start.Add(1019*time.Millisecond) {
		t.Fatal("forgot latest send time", timer.Deadline())
	}
}

func TestAntiDeadlockAndAmplification(t *testing.T) {
	start := time.Unix(1000, 0)
	r := tracker(t)
	var timer Timer
	state := TimerState{}
	timer.Arm(r, start, state)
	if timer.space != Initial || timer.Deadline() != start.Add(999*time.Millisecond) {
		t.Fatal("missing Initial anti-deadlock timer")
	}
	timer.Arm(r, start.Add(500*time.Millisecond), state)
	if timer.Deadline() != start.Add(999*time.Millisecond) {
		t.Fatal("rearm postponed anti-deadlock timer")
	}
	state.HandshakeKeys = true
	timer.Arm(r, start, state)
	if timer.space != Handshake {
		t.Fatal("anti-deadlock did not use Handshake")
	}
	state.PeerValidated = true
	timer.Arm(r, start, state)
	if !timer.Deadline().IsZero() {
		t.Fatal("idle validated connection armed")
	}
	sent(t, r, Handshake, 0, start, true, true)
	state.AmplificationBlocked = true
	timer.Arm(r, start, state)
	if !timer.Deadline().IsZero() {
		t.Fatal("amplification-blocked server armed")
	}
	state.AmplificationBlocked = false
	timer.Arm(r, start.Add(2*time.Second), state)
	if ev, ok := timer.Expire(r, start.Add(2*time.Second)); !ok || !ev.Probe {
		t.Fatal("restored credit failed to fire overdue PTO")
	}
	timer.DiscardKeys()
	r.Discard(Handshake)
	timer.Arm(r, start, state)
	if timer.Backoff() != 0 || !timer.Deadline().IsZero() {
		t.Fatal("key discard retained timer")
	}
}

func TestLossTimerPrecedesPTO(t *testing.T) {
	start := time.Unix(1000, 0)
	r := tracker(t)
	var timer Timer
	sent(t, r, Initial, 0, start, true, true)
	sent(t, r, Initial, 1, start, true, true)
	r.OnACK(Initial, ack(1, 1), start.Add(100*time.Millisecond), 0, 0, false)
	timer.Arm(r, start, TimerState{AmplificationBlocked: true})
	due := start.Add(112500 * time.Microsecond)
	if timer.Deadline() != due {
		t.Fatal("loss timer suppressed by amplification block")
	}
	ev, ok := timer.Expire(r, due)
	if !ok || ev.Probe || len(ev.Lost) != 1 || ev.Lost[0].Number != 0 || timer.Backoff() != 0 {
		t.Fatal("loss treated as PTO", ev)
	}
}

// While a confirmed connection is cut off, maxHeldPTOs of a path's PTOs come
// within maxSilentPTO, or slowPTOs base PTOs on a slow path. The period then
// doubles on from where it was, and an ACK starts over.
func TestPTOWhileCutOff(t *testing.T) {
	state := TimerState{PeerValidated: true, Confirmed: true, CutOff: true, MaxACKDelay: 25 * time.Millisecond}
	for _, rtt := range []time.Duration{50 * time.Millisecond, 2 * time.Second} {
		r, err := NewSent(256)
		if err != nil {
			t.Fatal(err)
		}
		var timer Timer
		now := time.Unix(1000, 0)
		for n, outage := uint64(0), 0; outage < 2; outage++ {
			r.RTT.Smoothed, r.RTT.Variation, r.RTT.Sampled = rtt, 0, true
			base := r.RTT.PTO(true, true, state.MaxACKDelay, 0)
			limit := max(maxSilentPTO, slowPTOs*base)
			start := now
			doublings, held, early := 0, 0, 0
			for probe := 0; probe < 32; probe++ {
				sent(t, r, Application, n, now, true, true)
				n++
				state.CutOff = true
				timer.Arm(r, now, state)
				due := timer.Deadline()
				want := base << doublings
				if want > limit && held < maxHeldPTOs {
					want = limit
					held++
				} else {
					doublings++
				}
				if due.Sub(now) != want {
					t.Fatalf("rtt %v, outage %d, probe %d after %v: gap %v, want %v", rtt, outage, probe, now.Sub(start), due.Sub(now), want)
				}
				timer.Arm(r, now.Add(want/2), state)
				if timer.Deadline() != due {
					t.Fatal("arming again moved the PTO by", timer.Deadline().Sub(due))
				}
				if _, ok := timer.Expire(r, due); !ok {
					t.Fatal("not due")
				}
				if now = due; now.Sub(start) < 30*time.Second {
					early++
				}
			}
			if held != maxHeldPTOs || early > 16 {
				t.Fatal("held", held, "probes in 30 s", early)
			}
			acked, err := r.OnACK(Application, ack(n-1, n-1), now, 0, 0, true)
			if err != nil {
				t.Fatal(err)
			}
			timer.Progress(acked, true)
		}
	}
}

// Otherwise every PTO doubles the period, in the handshake too.
func TestPTODoublesUnlessCutOff(t *testing.T) {
	for _, handshake := range []bool{false, true} {
		r := tracker(t)
		var timer Timer
		now := time.Unix(1000, 0)
		state, space := TimerState{PeerValidated: true, Confirmed: true}, Application
		if handshake {
			state.Confirmed, state.CutOff, space = false, true, Handshake
		}
		for n := uint64(0); n < 10; n++ {
			sent(t, r, space, n, now, true, true)
			timer.Arm(r, now, state)
			if gap := timer.Deadline().Sub(now); gap != 999*time.Millisecond<<n {
				t.Fatal("handshake", handshake, "probe", n, "gap", gap)
			}
			now = timer.Deadline()
			timer.Expire(r, now)
		}
	}
}

// A dead path beside a live one is probed at least every MaxBesidePTO, however
// long it has been dead, unless its RTT is too long for that.
func TestPTOBesideLivePath(t *testing.T) {
	for _, rtt := range []time.Duration{50 * time.Millisecond, 9 * time.Second} {
		r, err := NewSent(256)
		if err != nil {
			t.Fatal(err)
		}
		r.RTT.Smoothed, r.RTT.Variation, r.RTT.Sampled = rtt, 0, true
		var timer Timer
		now := time.Unix(1000, 0)
		state := TimerState{PeerValidated: true, Confirmed: true, Beside: true}
		base := r.RTT.PTO(true, true, 0, 0)
		limit := max(MaxBesidePTO, slowPTOs*base)
		want := base
		for n := uint64(0); n < 200; n++ {
			sent(t, r, Application, n, now, true, true)
			state.CutOff = n%2 == 1 // makes no difference
			timer.Arm(r, now, state)
			if gap := timer.Deadline().Sub(now); gap != want {
				t.Fatal("rtt", rtt, "probe", n, "gap", gap, "want", want)
			}
			now = timer.Deadline()
			timer.Expire(r, now)
			want = min(2*want, limit)
		}
	}
}

// A forgotten packet leaves flight as no evidence of anything, and a late ACK
// of it passes without being progress.
func TestForget(t *testing.T) {
	r := tracker(t)
	now := time.Unix(1000, 0)
	for n := uint64(0); n < 3; n++ {
		sent(t, r, Application, n, now, true, true)
	}
	flight, lost := r.BytesInFlight, r.LostBytes()
	r.Forget(Application, 1)
	r.Forget(Application, 1)
	if r.Outstanding(Application) != 2 || r.BytesInFlight != flight/3*2 || r.LostBytes() != lost {
		t.Fatal("outstanding", r.Outstanding(Application), "flight", r.BytesInFlight, "of", flight, "lost", r.LostBytes())
	}
	events, err := r.OnACK(Application, ack(1, 1), now.Add(time.Millisecond), 0, 0, true)
	if err != nil || len(events.Acked) != 0 {
		t.Fatal("late ACK", events.Acked, err)
	}
	if events, err = r.OnACK(Application, ack(0, 2), now.Add(time.Millisecond), 0, 0, true); err != nil || len(events.Acked) != 2 || r.BytesInFlight != 0 {
		t.Fatal("ACK of the rest", events.Acked, r.BytesInFlight, err)
	}
}

// A forgotten packet no longer counts among those that test the path for ECN,
// so a dead path's probes can't use the test up.
func TestForgetECNProbe(t *testing.T) {
	r := tracker(t)
	r.ecnPath = *NewECNPath()
	for n := uint64(0); n < 12; n++ {
		if err := r.OnSent(Application, Packet{Number: n, SentAt: time.Unix(1000, 0), Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0}); err != nil {
			t.Fatal(err)
		}
		if r.ecnPath.count != 1 {
			t.Fatal("after packet", n, "probes", r.ecnPath.count)
		}
		r.Forget(Application, n)
	}
	if r.ecnPath.count != 0 || r.ecnPath.State() != ECNTesting {
		t.Fatal("probes", r.ecnPath.count, "state", r.ecnPath.State())
	}
}

// A late ACK of a forgotten packet has its ECN counts checked as any other's.
func TestForgetKeepsECNEvidence(t *testing.T) {
	for _, counts := range []*[3]uint64{nil, {0, 0, 1}, {1, 0, 0}} {
		r := tracker(t)
		now := time.Unix(1000, 0)
		if err := r.OnSent(Application, Packet{SentAt: now, Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0}); err != nil {
			t.Fatal(err)
		}
		r.ecnPath.state = ECNCapable
		r.Forget(Application, 0)
		late := ack(0, 0)
		late.ECN = counts
		events, err := r.OnACK(Application, late, now.Add(time.Second), 0, 0, true)
		if err != nil || len(events.Acked) != 0 || events.ECN.Failed != (counts == nil) {
			t.Fatalf("counts %v: %+v %v", counts, events, err)
		}
		if marked := counts != nil && counts[2] == 1; marked != (events.ECN.CE == 1) || marked && (!events.ECNCongestion || !events.ECNSentAt.Equal(now)) {
			t.Fatalf("counts %v: %+v", counts, events)
		}
	}
}

// Losses on either side of a forgotten packet aren't one run of them: it may
// have arrived.
func TestForgetDividesLosses(t *testing.T) {
	for _, forget := range []bool{false, true} {
		r := tracker(t)
		now := time.Unix(1000, 0)
		r.RTT.Smoothed, r.RTT.Variation, r.RTT.Sampled = 50*time.Millisecond, 0, true
		for n := uint64(0); n < 3; n++ {
			sent(t, r, Application, n, now.Add(time.Duration(n)*10*time.Second), true, true)
		}
		if forget {
			r.Forget(Application, 1)
		}
		now = now.Add(20*time.Second + time.Millisecond)
		for n := uint64(3); n < 7; n++ {
			sent(t, r, Application, n, now, true, true)
		}
		events, err := r.OnACK(Application, ack(6, 6), now.Add(50*time.Millisecond), 0, 0, true)
		if err != nil || len(events.Lost) < 2 {
			t.Fatal(events.Lost, err)
		}
		if got := r.PersistentCongestion(0); got == forget {
			t.Fatal("forgotten", forget, "persistent congestion", got)
		}
	}
}

// ForgetBefore drops old packets the owner lets go, oldest first, but not the
// last few in flight, and the ledger doesn't grow while it does.
func TestForgetBefore(t *testing.T) {
	r, err := NewSent(256)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	for n := uint64(0); n < 20000; n++ {
		sent(t, r, Application, n, now, n%2 == 0, n%2 == 0)
		now = now.Add(time.Second)
		if _, ok := r.ForgetBefore(Application, now.Add(-time.Hour), 4, func(uint64) bool { return true }); ok != (n > 3600) {
			t.Fatal("packet", n, "forgot", ok)
		}
		if n > 200 {
			break
		}
	}
	for n := uint64(202); n < 20000; n++ {
		sent(t, r, Application, n, now, n%2 == 0, n%2 == 0)
		now = now.Add(time.Second)
		r.ForgetBefore(Application, now, 4, func(uint64) bool { return true })
		if got := r.Outstanding(Application); got != 4 {
			t.Fatal("in flight", got)
		}
	}
	if slots := len(r.spaces[Application].ledger.slots); slots > 1024 {
		t.Fatal("ledger grew to", slots, "slots")
	}
	if n := r.history.order.Len(); n > 16 {
		t.Fatal("history of", n, "records")
	}
	// What the owner keeps doesn't count among the newest.
	first, _ := r.spaces[Application].ledger.first()
	first += first % 2 // the odd ones are ACKs alone
	newest := r.spaces[Application].next - 2
	if _, ok := r.ForgetBefore(Application, now, 1, func(pn uint64) bool { return pn != first }); !ok || r.Outstanding(Application) != 2 {
		t.Fatal("left", r.Outstanding(Application), "in flight")
	}
	if _, ok := r.spaces[Application].ledger.packet(newest); !ok {
		t.Fatal("the newest went")
	}
}

// An old ACK alone just before the newest packets in flight goes too: a late ACK
// of it would be progress.
func TestForgetBeforeDropsLastACK(t *testing.T) {
	r := tracker(t)
	now := time.Unix(1000, 0)
	for n := uint64(0); n < 5; n++ {
		sent(t, r, Application, n, now, n > 0, n > 0)
	}
	if last, ok := r.ForgetBefore(Application, now.Add(time.Second), 4, func(uint64) bool { return true }); !ok || last != 0 || r.Outstanding(Application) != 4 {
		t.Fatal("forgot up to", last, ok, "leaving", r.Outstanding(Application))
	}
}

// A lone old loss doesn't keep the latest packets out of the history, or its
// index growing, however many were dropped since.
func TestOldLossLeavesHistoryIndexed(t *testing.T) {
	h := congestionHistory{capacity: 64}
	now := time.Unix(1000, 0)
	end := uint64(3 * maxLedgerSpan(h.capacity))
	for n := range end {
		h.sent(Application, &Packet{Number: n, SentAt: now.Add(time.Duration(n) * time.Second), AckEliciting: true}, true)
		if n == 0 {
			h.lost(Application, []Packet{{Number: 0}})
		} else if n > 16 {
			h.drop(Application, n-16)
		}
		if span := h.index[Application].span; h.order.Len() > 20 || span > maxLedgerSpan(h.capacity) {
			t.Fatal("packet", n, "history of", h.order.Len(), "spanning", span)
		}
	}
	h.lost(Application, []Packet{{Number: end - 2}, {Number: end - 1}})
	if !h.detect(time.Second / 2) {
		t.Fatal("the latest losses aren't in the history")
	}
}

// Packets dropped after a loss leave one record between it and a later one.
func TestForgottenRecordsMerge(t *testing.T) {
	h := congestionHistory{capacity: 4096}
	now := time.Unix(1000, 0)
	for n := range uint64(1000) {
		h.sent(Application, &Packet{Number: n, SentAt: now.Add(time.Duration(n) * time.Second), AckEliciting: true}, true)
	}
	h.lost(Application, []Packet{{Number: 0}})
	for n := uint64(1); n < 999; n++ {
		h.drop(Application, n)
	}
	h.lost(Application, []Packet{{Number: 999}})
	if n := h.order.Len(); n != 3 {
		t.Fatal(n, "records")
	}
	if h.detect(time.Second) {
		t.Fatal("one run of losses across dropped packets")
	}
}

// Each outage has its own held PTOs, even on a path that stays dead between.
func TestHeldPTOsPerOutage(t *testing.T) {
	r, err := NewSent(256)
	if err != nil {
		t.Fatal(err)
	}
	r.RTT.Smoothed, r.RTT.Variation, r.RTT.Sampled = 50*time.Millisecond, 0, true
	var timer Timer
	now := time.Unix(1000, 0)
	state := TimerState{PeerValidated: true, Confirmed: true}
	for n := uint64(0); n < 7+2*maxHeldPTOs; n++ {
		sent(t, r, Application, n, now, true, true)
		state.CutOff = false
		if n >= 7 && n != 7+maxHeldPTOs {
			state.CutOff = true
		} else {
			timer.Arm(r, now, state)
			state.CutOff = n >= 7
		}
		timer.Arm(r, now, state)
		if gap := timer.Deadline().Sub(now); n >= 7 && gap != maxSilentPTO {
			t.Fatal("PTO", n, "gap", gap)
		}
		now = timer.Deadline()
		timer.Expire(r, now)
	}
}

// Early data unacknowledged before the handshake is confirmed has no PTO, so
// it mustn't stop a client probing for a server that may be out of credit.
func TestAntiDeadlockDespiteEarlyData(t *testing.T) {
	start := time.Unix(1000, 0)
	r := tracker(t)
	if err := r.OnSent(Application, Packet{SentAt: start, Bytes: 100, AckEliciting: true, InFlight: true, EarlyData: true}); err != nil {
		t.Fatal(err)
	}
	for _, keys := range []bool{false, true} {
		var timer Timer
		timer.Arm(r, start, TimerState{HandshakeKeys: keys})
		want := Initial
		if keys {
			want = Handshake
		}
		if timer.Deadline().IsZero() || timer.space != want {
			t.Fatal("no anti-deadlock timer", keys, timer.space, timer.Deadline())
		}
	}
}

// Only a new connection starts from the shorter estimate, not one that moves.
func TestPathChangeKeepsInitialRTT(t *testing.T) {
	r := tracker(t)
	r.RTT = NewHandshakeRTT()
	r.ResetForPathChange()
	if r.RTT != NewRTT() {
		t.Fatal("RTT after a path change", r.RTT)
	}
}
