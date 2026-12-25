package recovery

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

// On a path that loses packets at random, without congestion, BBR keeps most
// of the link: the loss it learns as the path's baseline doesn't count as
// congestion. Under draft-07's responses it kept 9-75% at these rates.
func TestBBRHoldsLinkUnderRandomLoss(t *testing.T) {
	t.Parallel() // a long simulation, independent of other tests: slow under -race
	const d = 20 * time.Second
	for _, rtt := range []time.Duration{50 * time.Millisecond, 150 * time.Millisecond} {
		for _, loss := range []float64{0.02, 0.05} {
			b := NewBBR(1200)
			b.rng = rand.New(rand.NewPCG(3, 4))
			g := goodput(simulate(t, b, newLink(50e6, rtt, loss), d, nil), d)
			t.Logf("%v, %.0f%% loss: %.1f Mbit/s, baseline %.2f%%", rtt, 100*loss, g/1e6, 100*b.baseline.rate)
			if g < 0.85*50e6 {
				t.Fatalf("%v, %.0f%% loss: %.1f Mbit/s, want at least 42.5 of 50", rtt, 100*loss, g/1e6)
			}
			if b.baseline.rate < 0.5*loss || b.baseline.rate > 1.5*loss {
				t.Fatalf("%v, %.0f%% loss: baseline %.2f%%", rtt, 100*loss, 100*b.baseline.rate)
			}
		}
	}
}

// CE marks are congestion whatever the loss: cuts they made to the
// short-term bounds stay when the first baseline arrives, and others go.
func TestFirstBaselineKeepsCECuts(t *testing.T) {
	for _, ce := range []bool{false, true} {
		b := NewBBR(1200)
		b.state, b.maxBw, b.cwnd = bbrProbeBWCruise, 1e6, 100000
		b.bwLatest, b.inflightLatest = 5e5, 50000
		b.lossInRound, b.ceInRound = true, ce
		b.adaptLowerBoundsFromCongestion()
		if math.IsInf(b.bwShortterm, 1) {
			t.Fatal("no cut")
		}
		b.lossInRound, b.ceInRound = false, false
		b.dropPreBaselineCuts()
		if kept := !math.IsInf(b.bwShortterm, 1); kept != ce {
			t.Fatalf("CE cut %v: kept %v", ce, kept)
		}
	}
}

// The cuts to the short-term bounds made before there was a baseline
// answered random loss, so the first baseline drops them: a short transfer
// would otherwise cruise below the link until its next probe. On a 50 ms
// path at 1% loss they had BBR pacing at 96% of the link.
func TestBBRFirstBaselineDropsShortTermCuts(t *testing.T) {
	b := NewBBR(1200)
	b.rng = rand.New(rand.NewPCG(3, 4))
	var cut bool
	var at time.Time
	simulate(t, b, newLink(50e6, 50*time.Millisecond, 0.01), 5*time.Second, func(now time.Time) {
		if !b.baseline.learned {
			cut = cut || !math.IsInf(b.bwShortterm, 1)
		} else if at.IsZero() {
			at = now
			if !math.IsInf(b.bwShortterm, 1) || b.inflightShortterm != bbrInfinity {
				t.Fatalf("first baseline at %v left short-term bounds %.0f, %d", now.Sub(simStart), b.bwShortterm, b.inflightShortterm)
			}
		}
	})
	if !cut || at.IsZero() {
		t.Fatalf("cut before a baseline %v, baseline learned %v", cut, !at.IsZero())
	}
}

// Only the first baseline reports itself, again only once a stale one is
// dropped: a policer's baseline comes and goes, and each return would
// otherwise drop the bounds that hold BBR under it.
func TestLossBaselineReportsFirstOnly(t *testing.T) {
	noQueue := func(time.Duration) bool { return false }
	queue := func(time.Duration) bool { return true }
	var l lossBaseline
	learned := 0
	round := func(lost uint64, q func(time.Duration) bool) {
		l.noteLost(lost)
		l.noteRTT(time.Millisecond)
		if l.endRound(l.roundDelivered+1000-lost, true, q) {
			learned++
		}
	}
	round(0, noQueue)
	round(0, noQueue)
	for range bbrMinBaselineRounds {
		round(10, noQueue)
	}
	if learned != 1 || l.rate == 0 {
		t.Fatal("first baseline", learned, l.rate)
	}
	for range bbrBaselineRounds {
		round(0, noQueue)
	}
	round(10, noQueue)
	if l.rate == 0 || learned != 1 {
		t.Fatal("a baseline's return", learned, l.rate)
	}
	for range bbrStaleBaselineRounds {
		round(0, queue)
	}
	round(0, noQueue)
	for range bbrMinBaselineRounds {
		round(10, noQueue)
	}
	if learned != 2 {
		t.Fatal("after a stale baseline", learned, l.rate)
	}
}

func noQueueing(time.Duration) bool { return false }

// On a path whose delay varies and which loses packets at random, as a
// cellular link does, BBR still learns the random loss and keeps most of the
// link. The variation puts nearly every round's RTTs above the path's
// minimum; taken for a queue, that keeps the baseline at zero and BBR at
// about half the link.
func TestBBRHoldsLinkUnderJitterAndLoss(t *testing.T) {
	t.Parallel() // a long simulation, independent of other tests: slow under -race
	const d, seeds, rate = 40 * time.Second, 4, 30e6
	total := 0.0
	for seed := range uint64(seeds) {
		b := newBBRFlow(seed + 1)().(*BBR)
		top := 0.0
		l := bufferedLink(rate, 100*time.Millisecond, 2)
		l.loss, l.jitter = 0.02, 15*time.Millisecond
		got := goodput(simulate(t, b, l, d, func(time.Time) { top = max(top, b.baseline.rate) }), d) / rate
		t.Logf("seed %d: %.0f%% of the link, baseline at most %.2f%%", seed+1, 100*got, 100*top)
		if top == 0 {
			t.Errorf("seed %d: never learned the random loss", seed+1)
		}
		total += got
	}
	if mean := total / seeds; mean < 0.65 {
		t.Fatalf("goodput averaged %.0f%% of the link, want at least 65%%", 100*mean)
	}
}

// Once enough quiet rounds in a row look queued, a round's own spread of
// RTTs explains a lowest RTT, or losses, above the path's minimum, but only
// so far. Until then, and again after a round that shows no queue, nothing
// does.
func TestLossBaselineQueued(t *testing.T) {
	over := func(rtt time.Duration) bool { return rtt >= 50*time.Millisecond }
	for _, tc := range []struct {
		name string
		rtts []int // ms; negative for the first sample after a loss
		// want is the answer once enough rounds were refused, and strict
		// the answer before.
		want, strict bool
	}{
		{"no samples", nil, false, false},
		{"lowest at the path's, no loss", []int{40, 80, 80}, false, false},
		{"steady above the path's", []int{60, 60, 60}, true, true},
		{"lowest within the spread", []int{55, 65, 75}, false, true},
		{"lowest beyond the spread", []int{70, 75, 80}, true, true},
		{"loss below the average", []int{45, -60, 80, 80}, false, true},
		{"loss at the peak", []int{45, 60, 60, -80}, true, true},
		{"losses average below", []int{45, -50, 90, 90, -80}, false, true},
		{"loss near the path's", []int{40, 40, -45}, false, false},
	} {
		l := lossBaseline{baseRTT: 40 * time.Millisecond}
		for _, ms := range tc.rtts {
			if ms < 0 {
				l.noteLost(1200)
				ms = -ms
			}
			l.noteRTT(time.Duration(ms) * time.Millisecond)
		}
		for i := range bbrVariableDelayRounds {
			if got := l.queued(over); got != tc.strict {
				t.Errorf("%s: queued %t after %d refused rounds, want %t", tc.name, got, i, tc.strict)
			}
		}
		if got := l.queued(over); got != tc.want {
			t.Errorf("%s: queued %t once rounds were refused, want %t", tc.name, got, tc.want)
		}
		clear := lossBaseline{refused: bbrVariableDelayRounds, roundMinRTT: 40 * time.Millisecond}
		if clear.queued(over) || clear.refused != 0 {
			t.Errorf("a round with no queue left %d refused", clear.refused)
		}
	}
}

// On a short path the spread can exceed the lowest RTT, and still explains it.
func TestLossBaselineSpreadBeyondLowestRTT(t *testing.T) {
	for _, high := range []time.Duration{28 * time.Millisecond, 30 * time.Millisecond, 60 * time.Millisecond} {
		b := NewBBR(1200)
		l := &b.baseline
		l.baseRTT, l.refused = 5*time.Millisecond, bbrVariableDelayRounds
		l.noteLost(1200)
		l.noteRTT(10 * time.Millisecond)
		l.noteRTT(high)
		if l.queued(b.queueing) {
			t.Errorf("RTTs of 10 ms, at a loss, and %v over a path of 5 ms look queued", high)
		}
	}
}

// A stray early loss doesn't hide a burst lost at a queue's peak.
func TestLossBaselineWeighsLossesByBytes(t *testing.T) {
	over := func(rtt time.Duration) bool { return rtt >= 60*time.Millisecond }
	for _, tc := range []struct {
		early, late uint64 // packets lost before the RTTs of 50 and 80 ms
		want        bool
	}{{1, 40, true}, {40, 1, false}, {1, 1, false}} {
		l := lossBaseline{baseRTT: 40 * time.Millisecond, refused: bbrVariableDelayRounds}
		l.noteLost(tc.early * 1200)
		l.noteRTT(50 * time.Millisecond)
		l.noteRTT(90 * time.Millisecond)
		l.noteRTT(90 * time.Millisecond)
		l.noteLost(tc.late * 1200)
		l.noteRTT(80 * time.Millisecond)
		if got := l.queued(over); got != tc.want {
			t.Errorf("%d packets lost early and %d at the peak: queued %t, want %t", tc.early, tc.late, got, tc.want)
		}
	}
}

// A round that began while BBR probed says nothing about the path's delay,
// whether or not its RTTs show a queue.
func TestLossBaselineProbeKeepsRefusals(t *testing.T) {
	over := func(rtt time.Duration) bool { return rtt >= 50*time.Millisecond }
	for _, rtt := range []time.Duration{40 * time.Millisecond, 60 * time.Millisecond} {
		l := lossBaseline{refused: 3, prevQuiet: true}
		l.noteRTT(rtt)
		l.endRound(1200, true, over)
		if l.refused != 3 {
			t.Errorf("a probing round with an RTT of %v left %d refused, want 3", rtt, l.refused)
		}
	}
}

// The simulated link's jitter varies the delay of packets sent apart, and
// keeps those of a burst in order and their serialization time apart.
func TestSimLinkJitter(t *testing.T) {
	l := bufferedLink(30e6, 80*time.Millisecond, 2)
	l.jitter = 8 * time.Millisecond
	serialize := time.Duration(1200 / l.rate(simStart) * float64(time.Second))
	low, high := time.Duration(math.MaxInt64), time.Duration(0)
	for i := range 100 {
		now := simStart.Add(time.Duration(i) * time.Second)
		at, _, _ := l.transmit(now, 1200, false)
		low, high = min(low, at.Sub(now)), max(high, at.Sub(now))
	}
	if high-low < 2*l.jitter {
		t.Fatalf("delays from %v to %v with a jitter of %v", low, high, l.jitter)
	}
	var last time.Time
	for i := range 100 {
		at, ok, _ := l.transmit(simStart.Add(time.Hour), 1200, false)
		if !ok || i > 0 && at.Sub(last) < serialize {
			t.Fatalf("packet %d of a burst: admitted %t, %v after the one before, want at least %v", i, ok, at.Sub(last), serialize)
		}
		last = at
	}
}

// Where loss means congestion, the baseline stays at about zero throughout
// and BBR responds as draft-07 has it: a clean path, a shallow buffer, and a
// queue shared with NewReno flows, whose loss shows with a queue and is kept
// out, even when sixteen of them hold it standing past min_rtt's expiry. A
// policer is the exception it tolerates: cruising at the policed rate, BBR
// overruns the bucket now and then with no queue to show it, and learns a
// baseline that averages about 1%. It peaks near 14% for a moment after
// Startup, whose bandwidth estimate the policer's burst inflates, and is back
// to zero about a second later, so there the average is what counts.
func TestLossBaselineStaysZeroUnderCongestion(t *testing.T) {
	t.Parallel() // a long simulation, independent of other tests: slow under -race
	for _, tc := range []struct {
		name   string
		link   func() *simLink
		renos  int
		d      time.Duration
		seeds  uint64  // BBR seeds 1 to this, or just 3 if 0
		maxTop float64 // the highest baseline allowed, or for the policer, the highest average
	}{
		{"clean", func() *simLink { return bufferedLink(100e6, 50*time.Millisecond, 1) }, 0, 60 * time.Second, 0, 0.002},
		{"policer", func() *simLink {
			l := bufferedLink(100e6, 50*time.Millisecond, 1)
			l.policer = &simPolicer{rate: 10e6 / 8, burst: 64 * 1024}
			return l
		}, 0, 60 * time.Second, 0, 0.015},
		{"shallow buffer", func() *simLink { return bufferedLink(100e6, 50*time.Millisecond, 0.1) }, 0, 60 * time.Second, 0, 0.002},
		// On a path this short, a round spans NewReno's sawtooth: its queue
		// overflows and drains within the round.
		{"with NewReno", func() *simLink { return bufferedLink(10e6, 20*time.Millisecond, 1) }, 2, 60 * time.Second, 8, 0.002},
		{"jitter with NewReno", func() *simLink {
			l := bufferedLink(30e6, 80*time.Millisecond, 1)
			l.jitter = 8 * time.Millisecond
			return l
		}, 2, 40 * time.Second, 4, 0.002},
		{"standing queue", func() *simLink { return bufferedLink(20e6, 50*time.Millisecond, 4) }, 16, 90 * time.Second, 0, 0.002},
	} {
		seeds := []uint64{3}
		if tc.seeds > 0 {
			seeds = nil
			for s := range tc.seeds {
				seeds = append(seeds, s+1)
			}
		}
		for _, seed := range seeds {
			b := newBBRFlow(seed)().(*BBR)
			top, sum, n := 0.0, 0.0, 0
			var high time.Time // when the baseline was last above 8%
			flows := []*simFlow{{c: b, observe: func(now time.Time) {
				top = max(top, b.baseline.rate)
				sum += b.baseline.rate
				n++
				if b.baseline.rate > 0.08 {
					high = now
				}
			}}}
			for i := range tc.renos {
				flows = append(flows, &simFlow{c: newRenoFlow(), start: simStart.Add(3*time.Second + time.Duration(i)*100*time.Millisecond)})
			}
			simulateFlows(t, tc.link(), tc.d, flows...)
			t.Logf("%s, seed %d: baseline at most %.3f%%, %.3f%% at the end", tc.name, seed, 100*top, 100*b.baseline.rate)
			if tc.name == "policer" {
				if late := high.Sub(simStart); !high.IsZero() && late > 1500*time.Millisecond {
					t.Fatalf("%s, seed %d: baseline above 8%% at %v, want only just after Startup", tc.name, seed, late)
				}
				if top > 0.145 { // 13.7% when written, under bbrMaxLossBaseline
					t.Fatalf("%s, seed %d: baseline peaked at %.3f%%, want at most 14.5%%", tc.name, seed, 100*top)
				}
				if top = sum / float64(n); top > tc.maxTop {
					t.Fatalf("%s, seed %d: baseline averaged %.3f%%, want at most %.1f%%", tc.name, seed, 100*top, 100*tc.maxTop)
				}
			}
			if top > tc.maxTop {
				t.Fatalf("%s, seed %d: baseline reached %.3f%%, want at most %.1f%%", tc.name, seed, 100*top, 100*tc.maxTop)
			}
		}
	}
}

// The baseline averages quiet rounds' loss, ignores rounds BBR began while
// probing, the round after one, whose loss is the probe's, and rounds with
// a queue, and caps what it discounts.
func TestLossBaselineRounds(t *testing.T) {
	noQueue := func(time.Duration) bool { return false }
	queue := func(time.Duration) bool { return true }
	var l lossBaseline
	l.endRound(0, true, noQueue)
	l.endRound(0, true, noQueue)
	// Quiet rounds after quiet ones, each losing 50 of 1000 bytes: the
	// baseline waits for bbrMinBaselineRounds of them.
	for i := range bbrMinBaselineRounds {
		if l.rate != 0 {
			t.Fatal("baseline after", i, "rounds", l.rate)
		}
		l.noteLost(50)
		l.noteRTT(time.Millisecond)
		l.endRound(l.roundDelivered+950, true, noQueue)
	}
	if l.rate != 0.05 {
		t.Fatal("quiet rounds", l.rate)
	}
	// A round that ends as BBR starts to probe stays out.
	l.noteLost(500)
	l.noteRTT(time.Millisecond)
	l.endRound(l.roundDelivered+500, false, noQueue)
	if l.rate != 0.05 {
		t.Fatal("round ending in a probe", l.rate)
	}
	// So does the probing round.
	l.noteLost(500)
	l.endRound(l.roundDelivered+500, true, noQueue)
	if l.rate != 0.05 {
		t.Fatal("probing round", l.rate)
	}
	// So does the quiet round after it, which sees the probe's loss.
	l.noteLost(500)
	l.endRound(l.roundDelivered+500, true, noQueue)
	if l.rate != 0.05 {
		t.Fatal("round after the probe", l.rate)
	}
	// A quiet round with a queue is kept out too.
	l.noteLost(500)
	l.noteRTT(time.Millisecond)
	l.endRound(l.roundDelivered+500, true, queue)
	if l.rate != 0.05 {
		t.Fatal("queued round", l.rate)
	}
	// So is one whose lowest RTT shows none, if the first RTT after a loss
	// in it shows one: a queue that overflowed and drained within the round.
	over3ms := func(rtt time.Duration) bool { return rtt >= 3*time.Millisecond }
	l.noteRTT(time.Millisecond)
	l.noteLost(500)
	l.noteRTT(5 * time.Millisecond)
	l.endRound(l.roundDelivered+500, true, over3ms)
	if l.rate != 0.05 {
		t.Fatal("round with a queue at its loss", l.rate)
	}
	// Only that first sample counts: a later one with a queue, or one before
	// the loss, doesn't keep the round out.
	l.noteRTT(5 * time.Millisecond)
	l.noteLost(100)
	l.noteRTT(time.Millisecond)
	l.noteRTT(5 * time.Millisecond)
	l.endRound(l.roundDelivered+900, true, over3ms)
	if l.rate == 0.05 {
		t.Fatal("round with a queue away from its loss", l.rate)
	}
	rate := l.rate
	// A lossless quiet round lowers it; heavy loss is capped.
	l.endRound(l.roundDelivered+1000, true, noQueue)
	if l.rate >= rate {
		t.Fatal("lossless round", l.rate, rate)
	}
	for range bbrBaselineRounds {
		l.noteLost(900)
		l.endRound(l.roundDelivered+100, true, noQueue)
	}
	if l.rate != bbrMaxLossBaseline {
		t.Fatal("cap", l.rate)
	}
	// Rounds that all show a queue keep the baseline, until there have been
	// bbrStaleBaselineRounds of them.
	for range bbrStaleBaselineRounds - 1 {
		l.noteRTT(time.Millisecond)
		l.endRound(l.roundDelivered+1000, true, queue)
	}
	if l.rate != bbrMaxLossBaseline {
		t.Fatal("queued rounds", l.rate)
	}
	l.noteRTT(time.Millisecond)
	l.endRound(l.roundDelivered+1000, true, queue)
	if l.rate != 0 || l.count != 0 {
		t.Fatal("stale", l.rate, l.count)
	}
}

// A round that starts on the ACK that moves BBR into ProbeRTT or a probe
// isn't quiet: its start state is taken after the state machine has run.
func TestBBRRoundStartStateAfterTransition(t *testing.T) {
	for _, tc := range []struct {
		state bbrState
		want  bool
	}{{bbrProbeRTT, false}, {bbrProbeBWRefill, false}, {bbrProbeBWCruise, true}, {bbrProbeBWDown, true}} {
		b := NewBBR(1200)
		b.baseline.roundQuiet = !tc.want
		b.roundStart, b.state = true, tc.state
		b.noteRoundStartState()
		if b.baseline.roundQuiet != tc.want {
			t.Fatalf("round starting in state %d: quiet %v, want %v", tc.state, b.baseline.roundQuiet, tc.want)
		}
	}
}

// The first RTT after a loss is judged at the round's end, against the
// path's lowest RTT by then: a sample that showed no queue against the
// reference when it came can show one against a lower RTT seen later.
func TestLossBaselineJudgesLossRTTAtRoundEnd(t *testing.T) {
	b := NewBBR(1200)
	b.baseline.endRound(0, true, b.queueing)
	b.baseline.endRound(0, true, b.queueing)
	b.baseline.noteRTT(60 * time.Millisecond)
	b.baseline.noteLost(100)
	b.baseline.noteRTT(60 * time.Millisecond)
	b.baseline.noteRTT(40 * time.Millisecond)
	b.baseline.endRound(b.baseline.roundDelivered+900, true, b.queueing)
	if b.baseline.count != 0 {
		t.Fatal("a round whose loss came 20 ms above the path's RTT joined the baseline")
	}
}

// Without a baseline any loss in a loss round is congestion, as draft-07
// has it. With one, the loss round's own loss, counted from its start,
// must exceed it by the threshold and by sampling noise: three standard
// deviations, wider for a short round, but at most bbrMaxLossMargin.
func TestRoundCongested(t *testing.T) {
	b := NewBBR(1200)
	// A loss round of packets, of which a share were lost, that began
	// after 5000 bytes were delivered.
	round := func(share float64, packets uint64) {
		lost := uint64(share * float64(packets*1200))
		b.lossRoundFrom, b.lossRoundLost, b.delivered = 5000, lost, 5000+packets*1200-lost
	}
	round(0.001, 1000)
	if !b.roundCongested() {
		t.Fatal("no baseline: any loss is congestion")
	}
	b.baseline.rate = 0.05
	// 1000 packets: margin 3*sqrt(0.05*0.95/1000) = 2.1%, so above 9.1%.
	for _, tc := range []struct {
		rate    float64
		packets uint64
		want    bool
	}{{0.08, 1000, false}, {0.095, 1000, true}, {0.095, 100, false}, {0.15, 100, true}, {0.13, 10, true}} {
		round(tc.rate, tc.packets)
		if got := b.roundCongested(); got != tc.want {
			t.Fatalf("round loss %.1f%% of %d packets: congested %v, want %v", 100*tc.rate, tc.packets, got, tc.want)
		}
	}
}

// The baseline discounts lost bytes, never CE marks: those always mean
// congestion, for the in-flight limit and for the short-term bounds.
func TestBaselineDiscountsLossNotCE(t *testing.T) {
	b := NewBBR(1200)
	b.baseline.rate = 0.05
	for _, tc := range []struct {
		lost, ce uint64
		want     bool
	}{{60, 0, false}, {80, 0, true}, {0, 30, true}, {40, 15, false}, {40, 25, true}} {
		const scale = 10 * 1200 // 10,000 packets in flight, whose random loss varies little
		if got := b.isInflightTooHigh(tc.lost*scale, tc.ce*scale, 1000*scale); got != tc.want {
			t.Fatalf("%d lost and %d marked of 1000 at a 5%% baseline: too high %v, want %v", tc.lost, tc.ce, got, tc.want)
		}
	}
	b.lossRoundFrom, b.lossRoundLost, b.delivered = 0, 0, 1200*1000
	if b.roundCongested() {
		t.Fatal("no loss or marks")
	}
	b.ceInRound = true
	if !b.roundCongested() {
		t.Fatal("CE marks with a baseline")
	}
}

// With few packets in flight, random loss is often well above its average:
// that isn't congestion, while loss beyond what chance explains is.
func TestInflightLimitAllowsForChance(t *testing.T) {
	const base, queue = 100 * time.Millisecond, 120 * time.Millisecond
	b := NewBBR(1200)
	b.baseline.noteRTT(base)
	for _, tc := range []struct {
		baseline       float64
		rtt            time.Duration
		inflight, lost uint64 // packets
		want           bool
	}{
		{0.05, base, 140, 15, false}, // 10.7%
		{0.05, base, 140, 18, true},  // 12.9%
		{0.05, base, 2000, 150, false},
		{0.05, base, 2000, 180, true}, // 9%: less room for chance
		{0.05, queue, 140, 15, true},  // a queue explains the loss
		{0.05, queue, 140, 9, false},  // 6.4%: within the 2%
		{0, base, 140, 4, true},       // no random loss known: the draft's 2%
	} {
		b.baseline.rate, b.lastRTT = tc.baseline, tc.rtt
		if got := b.isInflightTooHigh(tc.lost*1200, 0, tc.inflight*1200); got != tc.want {
			t.Errorf("%d of %d packets lost, baseline %.0f%%: too high %v, want %v", tc.lost, tc.inflight, 100*tc.baseline, got, tc.want)
		}
	}
}

// Startup that ends far below the link's rate, by mistake, doesn't hold BBR
// there: its probes for bandwidth outlast the path's random loss. Without
// room for chance in each probe's few packets it stayed at 16-72 Mbit/s.
func TestBBRRecoversFromEarlyStartupExit(t *testing.T) {
	t.Parallel() // a long simulation, independent of other tests: slow under -race
	const d, half = 30 * time.Second, 15 * time.Second
	for seed := uint64(1); seed <= 3; seed++ {
		b := newBBRFlow(seed)().(*BBR)
		var start time.Time
		var early uint64
		r := simulate(t, b, newLink(200e6, 100*time.Millisecond, 0.05), d, func(now time.Time) {
			if start.IsZero() {
				start = now
			}
			if b.state == bbrStartup && b.maxBw*8 > 20e6 {
				b.fullBwReached = true
				b.inflightLongterm = max(b.bdp, b.inflightLatest)
			}
			if now.Sub(start) < half {
				early = b.delivered
			}
		})
		g := float64(r.delivered-early) * 8 / half.Seconds()
		t.Logf("seed %d: %.0f Mbit/s in the second half", seed, g/1e6)
		if g < 150e6 {
			t.Errorf("seed %d: %.0f Mbit/s, want at least 150 of 200", seed, g/1e6)
		}
	}
}

// The estimate of where congestion crossed the threshold discounts the
// baseline from loss only: when the loss is within it, the marks alone
// cross at 2%, below the flight they were seen at.
func TestInflightAtCongestion(t *testing.T) {
	b := NewBBR(1200)
	b.baseline.rate = 0.05
	b.lastRTT = 100 * time.Millisecond
	b.baseline.noteRTT(b.lastRTT)
	if got := b.inflightAtCongestion(1200, 120000, 0, 3600); got >= 120000 || got != inflightAtLoss(1200, 120000, 3600, bbrLossThresh) {
		t.Fatal("marks only:", got)
	}
	// The 5% baseline, 5% for so few packets' chance, and the 2%.
	if got := b.inflightAtCongestion(1200, 120000, 14400, 1200); got != inflightAtLoss(1200, 120000, 15600, 0.12) {
		t.Fatal("loss above the baseline:", got)
	}
}

// A queue shows as an RTT above the path's lowest by an eighth, between 4
// and 16 ms; before any RTT, there is no telling, so it counts as one. The
// lowest RTT never expires: min_rtt, refreshed while another flow holds a
// standing queue, would let that queue pass for none.
func TestBBRQueueing(t *testing.T) {
	b := NewBBR(1200)
	if !b.queueing(50 * time.Millisecond) {
		t.Fatal("no RTT yet")
	}
	b.baseline.noteRTT(50 * time.Millisecond)
	for _, tc := range []struct {
		rtt  time.Duration
		want bool
	}{{55 * time.Millisecond, false}, {57 * time.Millisecond, true}, {0, true}} {
		if got := b.queueing(tc.rtt); got != tc.want {
			t.Fatalf("RTT %v over 50ms: queueing %v, want %v", tc.rtt, got, tc.want)
		}
	}
	b.minRTT = 80 * time.Millisecond
	b.baseline.noteRTT(80 * time.Millisecond)
	if !b.queueing(80 * time.Millisecond) {
		t.Fatal("an expired min_rtt resets the reference")
	}
	b = NewBBR(1200)
	b.baseline.noteRTT(400 * time.Millisecond)
	if b.queueing(415*time.Millisecond) || !b.queueing(416*time.Millisecond) {
		t.Fatal("16 ms cap")
	}
}

// The time the peer held an ACK back is no part of the path's RTT, but a peer
// that overstates it can't take the RTT below the path's lowest, nor raise
// one that is lower still.
func TestBBRNetworkRTT(t *testing.T) {
	const ms = time.Millisecond
	b := NewBBR(1200)
	if got := b.networkRTT(100*ms, 20*ms); got != 100*ms {
		t.Fatal("first sample", got)
	}
	b.baseline.noteRTT(100 * ms)
	for _, tc := range []struct{ rtt, held, want time.Duration }{
		{120 * ms, 0, 120 * ms}, {120 * ms, 15 * ms, 105 * ms}, {120 * ms, 25 * ms, 100 * ms}, {90 * ms, 25 * ms, 90 * ms},
	} {
		if got := b.networkRTT(tc.rtt, tc.held); got != tc.want {
			t.Errorf("RTT %v with the ACK held %v: %v, want %v", tc.rtt, tc.held, got, tc.want)
		}
	}
}

// ACKs the peer held back don't make a round look queued, so its random loss
// still joins the baseline.
func TestLossBaselineIgnoresHeldACKs(t *testing.T) {
	for _, held := range []time.Duration{0, 20 * time.Millisecond} {
		b := testBBR()
		now := time.Unix(1, 0)
		b.baseline.noteRTT(100 * time.Millisecond)
		b.baseline.roundMinRTT = 0
		b.nextRoundDelivered = 1 << 20 // the ACK is within a round
		b.OnACK(ACKEvent{Acked: []Packet{{Bytes: 1200, InFlight: true}},
			Rate:   RateSample{NewlyAcked: 1200, TotalDelivered: 1200, InFlight: 12000, RTT: 120 * time.Millisecond, ACKDelay: held},
			Flight: 12000, Now: now})
		if got, want := b.baseline.roundMinRTT, 120*time.Millisecond-held; got != want {
			t.Errorf("ACK held %v: round's RTT %v, want %v", held, got, want)
		}
	}
}

// A probe's loss is judged by the RTT of the ACK that revealed it, not of the
// one before, and by the last one known if a timer did. So are CE marks.
func TestBBRProbeLossUsesItsACKsRTT(t *testing.T) {
	const base, queue = 100 * time.Millisecond, 120 * time.Millisecond
	now := time.Unix(1, 0)
	for _, tc := range []struct {
		name            string
		last, rtt, held time.Duration
		ends            bool
	}{
		{"queue appears", base, queue, 0, true},
		{"queue clears", queue, base, 0, false},
		{"held ACK", queue, queue, 20 * time.Millisecond, false},
		{"timer, queue before", queue, 0, 0, true},
		{"timer, no queue before", base, 0, 0, false},
	} {
		probing := func() *BBR {
			b := testBBR()
			b.baseline.noteRTT(base)
			b.baseline.rate, b.lastRTT = 0.05, tc.last
			b.checkProbeLoss = true
			return b
		}
		// 15 of 140 packets: more than 7%, but within chance.
		b := probing()
		b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 1200, InFlight: true, SentAt: now, Delivery: DeliveryState{InFlight: 140 * 1200}}},
			TotalLost: 15 * 1200, RTT: tc.rtt, ACKDelay: tc.held, Now: now})
		if ended := !b.checkProbeLoss; ended != tc.ends {
			t.Errorf("%s: loss ended the probe: %v, want %v", tc.name, ended, tc.ends)
		}
		if tc.rtt == 0 {
			continue
		}
		b = probing()
		b.OnACK(ACKEvent{Acked: []Packet{{Bytes: 1200, InFlight: true}},
			Rate:   RateSample{NewlyAcked: 1200, TotalDelivered: 1200, InFlight: 140 * 1200, Lost: 15 * 1200, CE: 1200, NewCE: 1200, RTT: tc.rtt, ACKDelay: tc.held},
			Flight: 120000, Now: now})
		if ended := !b.checkProbeLoss; ended != tc.ends {
			t.Errorf("%s: a mark ended the probe: %v, want %v", tc.name, ended, tc.ends)
		}
	}
}

// On a buffer too shallow to show a queue, Startup still ends on loss: an
// overflow loses more than any baseline would discount. Under a queue
// requirement alone it ran on, dropping 6.9%, 14.7% and 4.7% of its first
// 3 s of packets on these paths, where it drops 3.2%, 7.2% and 2.2%.
func TestBBRStartupExitsOnShallowBufferLoss(t *testing.T) {
	for _, tc := range []struct {
		bps      float64
		rtt      time.Duration
		bdps     float64
		maxDrops float64
	}{
		{100e6, 50 * time.Millisecond, 0.1, 0.045},
		{100e6, 100 * time.Millisecond, 0.05, 0.1},
		{50e6, 30 * time.Millisecond, 0.1, 0.03},
	} {
		r := simulate(t, newBBRFlow(3)(), bufferedLink(tc.bps, tc.rtt, tc.bdps), 3*time.Second, nil)
		drops := float64(r.dropped) / float64(max(r.sent, 1))
		t.Logf("%.0f Mbit/s, %v, %.2f BDP: %.1f%% of packets dropped", tc.bps/1e6, tc.rtt, tc.bdps, 100*drops)
		if drops > tc.maxDrops {
			t.Fatalf("%.0f Mbit/s, %v, %.2f BDP: %.1f%% dropped, want at most %.1f%%", tc.bps/1e6, tc.rtt, tc.bdps, 100*drops, 100*tc.maxDrops)
		}
	}
}
