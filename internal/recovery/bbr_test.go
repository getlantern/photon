package recovery

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

func testBBR() *BBR {
	b := NewBBR(1200)
	b.rng = rand.New(rand.NewPCG(5, 6))
	return b
}

// A lost MTU probe shows the path is smaller, not congested: it neither
// starts recovery nor counts as a loss, in BBR or in the sampler's total.
func TestBBRIgnoresLostMTUProbe(t *testing.T) {
	b := testBBR()
	probe := Packet{Number: 1, Bytes: 1452, AckEliciting: true, InFlight: true, MTUProbe: true}
	b.OnLoss(LossEvent{Lost: []Packet{probe}, Now: time.Unix(1, 0)})
	if b.inRecovery || b.lossInRound || b.lossEventsInRound != 0 {
		t.Fatal("a lost MTU probe counted as congestion")
	}
	r, _ := NewSent(16)
	start := time.Unix(100, 0)
	for i := range uint64(5) {
		p := Packet{Number: i, SentAt: start, Bytes: 1200, AckEliciting: true, InFlight: true}
		if i == 0 {
			p.Bytes, p.MTUProbe = 1452, true
		}
		if err := r.OnSent(Application, p); err != nil {
			t.Fatal(err)
		}
	}
	events := rateACK(t, r, 1, 4, start.Add(50*time.Millisecond))
	if len(events.Lost) != 1 || r.LostBytes() != 0 || events.Rate.Lost != 0 {
		t.Fatal("lost MTU probe counted in the loss total", r.LostBytes(), events.Rate.Lost)
	}
}

// The first smoothed RTT replaces the initial pacing rate, which assumed a
// 1 ms RTT, with the initial window over that RTT; the raw sample, inflated
// by the peer's ACK delay, isn't used.
func TestBBRPacingRateFromFirstRTT(t *testing.T) {
	b := testBBR()
	b.OnACK(ACKEvent{Rate: RateSample{NewlyAcked: 1200, RTT: 125 * time.Millisecond, TotalDelivered: 1200}, SmoothedRTT: 100 * time.Millisecond, Now: time.Unix(1, 0)})
	if want := uint64(bbrStartupPacingGain * float64(b.initialWindow) / 0.1); b.PacingRate() != want {
		t.Fatalf("pacing rate %d after a 100ms RTT, want %d", b.PacingRate(), want)
	}
}

// C.is_cwnd_limited is whether a send filled the window in the last
// packet-timed round trip.
func TestBBRCwndLimitedLastsARound(t *testing.T) {
	b := testBBR()
	now := time.Unix(1, 0)
	b.OnPacketSent(SentEvent{Bytes: 1200, Flight: b.cwnd - 1200, Now: now})
	if !b.cwndLimited {
		t.Fatal("a send that filled the window didn't mark it")
	}
	// A round ends with no further full-window send: the mark lasts it.
	b.delivered, b.nextRoundDelivered = 1200, 0
	b.OnACK(ACKEvent{Rate: RateSample{NewlyAcked: 1200, PriorDelivered: 0, TotalDelivered: 1200}, Now: now})
	if !b.cwndLimited {
		t.Fatal("cwnd-limited mark didn't last the round it was set in")
	}
	b.OnACK(ACKEvent{Rate: RateSample{NewlyAcked: 1200, PriorDelivered: 1200, TotalDelivered: 2400}, Now: now})
	if b.cwndLimited {
		t.Fatal("cwnd-limited mark outlived a round with no full-window send")
	}
}

// A detection that declares several packets lost is one loss event, and each
// packet is charged only the loss up to its own turn, so a burst doesn't
// collapse inflight_longterm.
func TestBBRLossBatch(t *testing.T) {
	var lost []Packet
	for i := range uint64(10) {
		lost = append(lost, Packet{Number: i, Bytes: 1200, InFlight: true, Delivery: DeliveryState{InFlight: 120000}})
	}
	b := testBBR()
	b.OnLoss(LossEvent{Lost: lost, TotalLost: 12000, TotalDelivered: 50000, Now: time.Unix(1, 0)})
	if b.lossEventsInRound != 1 {
		t.Fatal("loss events", b.lossEventsInRound, "want 1 for one detection")
	}
	if b.delivered != 50000 || b.lossRoundDelivered != 50000 {
		t.Fatal("loss round marked at delivered", b.lossRoundDelivered, "want the current 50000")
	}
	// In ProbeBW_UP the burst is too much loss, and moves BBR down.
	b = testBBR()
	b.state, b.checkProbeLoss = bbrProbeBWUp, true
	b.OnLoss(LossEvent{Lost: lost, TotalLost: 12000, TotalDelivered: 50000, Now: time.Unix(1, 0)})
	// Losses cross 2% of 120000 bytes at the third packet: the estimate is
	// just under the 118800 bytes in flight before it.
	if b.inflightLongterm < 118000 || b.inflightLongterm > 120000 || b.state != bbrProbeBWDown {
		t.Fatal("inflight_longterm", b.inflightLongterm, "want just under 118800, state", b.state)
	}
}

// ProbeRTT holds the sender below the path, so BBR asks the owner to mark it
// application limited; recovery ends only on an in-flight packet sent after
// it began.
func TestBBRProbeRTTForcesAppLimitedAndRecoveryNeedsData(t *testing.T) {
	b := testBBR()
	if b.ForcesAppLimited() {
		t.Fatal("Startup forced app limited")
	}
	b.enterProbeRTT()
	if !b.ForcesAppLimited() {
		t.Fatal("ProbeRTT didn't force app limited")
	}
	b = testBBR()
	start := time.Unix(1, 0)
	b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 1200, InFlight: true}}, TotalLost: 1200, Now: start})
	later := start.Add(time.Millisecond)
	b.OnACK(ACKEvent{Acked: []Packet{{SentAt: later, Bytes: 50}}, Rate: RateSample{NewlyAcked: 1200, TotalDelivered: 1200}, Now: later})
	if !b.inRecovery {
		t.Fatal("an ACK-only packet ended recovery")
	}
	b.OnACK(ACKEvent{Acked: []Packet{{SentAt: later, Bytes: 1200, InFlight: true}}, Rate: RateSample{NewlyAcked: 1200, TotalDelivered: 2400}, Now: later})
	if b.inRecovery {
		t.Fatal("an in-flight packet sent after the loss didn't end recovery")
	}
}

// Persistent congestion restarts recovery, so the window it cuts is restored
// only once a packet sent after it is acknowledged, not by an earlier one in
// the same ACK.
func TestBBRPersistentCongestionRestartsRecovery(t *testing.T) {
	b := testBBR()
	start := time.Unix(1, 0)
	b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 1200, InFlight: true}}, TotalLost: 1200, Now: start})
	b.cwnd = 100000
	blackout := start.Add(5 * time.Second)
	b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 1200, InFlight: true}}, TotalLost: 2400, Flight: 2400, Now: blackout})
	b.OnPersistentCongestion()
	cut := b.cwnd
	// A packet sent between the first loss and persistent congestion.
	b.OnACK(ACKEvent{Acked: []Packet{{SentAt: start.Add(time.Second), Bytes: 1200, InFlight: true}}, Rate: RateSample{NewlyAcked: 1200, TotalDelivered: 1200}, Flight: 1200, Now: blackout})
	if !b.inRecovery || b.cwnd > max(cut, b.minPipeCwnd())+1200 {
		t.Fatalf("recovery ended or window %d restored by a packet sent before persistent congestion (cut to %d)", b.cwnd, cut)
	}
}

// The ACK that starts a loss round in Startup can exit Startup on high loss,
// even though the same ACK ends recovery.
func TestBBRStartupExitsOnHighLoss(t *testing.T) {
	b := testBBR()
	start := time.Unix(1, 0)
	b.delivered = 100000
	// The path's RTT was 30 ms, so the 50 ms the ACK shows is a queue: the
	// loss comes from a buffer overflowing, not at random.
	b.baseline.noteRTT(30 * time.Millisecond)
	// The first loss starts recovery before the packet is sent; the rest are
	// detected after it, so its sample counts them.
	sentAt := start.Add(time.Millisecond)
	for i := range bbrStartupFullLossCnt {
		at := start
		if i > 0 {
			at = sentAt.Add(time.Millisecond)
		}
		b.OnLoss(LossEvent{Lost: []Packet{{Number: uint64(i), Bytes: 1200, InFlight: true}}, TotalLost: uint64(i+1) * 1200, TotalDelivered: 100000, Now: at})
	}
	// The in-flight packet, acknowledged with 5% of its flight lost since it
	// was sent.
	later := start.Add(50 * time.Millisecond)
	b.OnACK(ACKEvent{Acked: []Packet{{SentAt: sentAt, Bytes: 1200, InFlight: true}},
		Rate:   RateSample{NewlyAcked: 1200, PriorDelivered: 100000, TotalDelivered: 101200, Lost: uint64(bbrStartupFullLossCnt-1) * 1200, InFlight: 120000, RTT: 50 * time.Millisecond},
		Flight: 100000, Now: later})
	if !b.fullBwReached || b.state == bbrStartup {
		t.Fatal("Startup didn't exit on high loss, state", b.state)
	}
	if b.inRecovery {
		t.Fatal("the ACK didn't also end recovery")
	}
}

// Restarting from idle starts a new ACK-aggregation interval with nothing
// delivered in it, so one small ACK after the restart isn't aggregation.
func TestBBRIdleRestartClearsExtraAcked(t *testing.T) {
	b := testBBR()
	b.bw, b.cwnd, b.extraAckedDelivered = 1e6, 1_000_000, 100000
	restart := time.Unix(10, 0)
	b.OnPacketSent(SentEvent{Bytes: 1200, AppLimited: true, Now: restart})
	b.updateACKAggregation(RateSample{NewlyAcked: 1200}, restart.Add(50*time.Millisecond))
	if b.extraAcked > 1200 {
		t.Fatal("extra_acked", b.extraAcked, "after an idle restart, want at most the ACK's 1200")
	}
}

// A send that ends ProbeRTT bounds the restored window by ProbeBW_CRUISE's
// cap at once, not at the next ACK.
func TestBBRProbeRTTExitOnSendBoundsWindow(t *testing.T) {
	b := testBBR()
	b.fullBwReached, b.bw, b.minRTT = true, 1e6, 100*time.Millisecond
	b.inflightLongterm, b.priorCwnd = 100000, 120000
	b.enterProbeRTT()
	b.cwnd = b.minPipeCwnd()
	start := time.Unix(10, 0)
	b.probeRTTDoneStamp = start
	b.OnPacketSent(SentEvent{Bytes: 1200, AppLimited: true, Now: start.Add(time.Millisecond)})
	if b.state != bbrProbeBWCruise {
		t.Fatal("state", b.state, "want ProbeBW_CRUISE")
	}
	if want := b.inflightWithHeadroom(); b.cwnd != want {
		t.Fatal("window", b.cwnd, "after leaving ProbeRTT, want the Cruise cap", want)
	} // A ProbeRTT that interrupted Drain ends Startup here, so this send's
	// loss is evidence of congestion.
	if !b.startupDoneAt.Equal(start.Add(time.Millisecond)) {
		t.Fatal("Startup's end", b.startupDoneAt, "want this send's time")
	}
	b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 1200, InFlight: true, SentAt: start.Add(time.Millisecond)}}, TotalLost: 1200, Now: start.Add(time.Second)})
	if !b.lostSinceStartup {
		t.Fatal("the send's loss counted as Startup's")
	}
}

// A loss that ends a bandwidth probe applies ProbeBW_DOWN's pacing rate and
// the lowered inflight_longterm at once: a timer-detected loss can be
// followed by sends with no ACK in between.
func TestBBRProbeLossAppliesDownControls(t *testing.T) {
	b := testBBR()
	b.fullBwReached, b.bw, b.minRTT, b.pacingRate = true, 1e6, 100*time.Millisecond, 1.25e6
	b.startProbeBWUp(RateSample{})
	b.checkProbeLoss = true
	b.cwnd, b.inflightLongterm = 200000, 200000
	b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 12000, InFlight: true, Delivery: DeliveryState{InFlight: 120000}}}, TotalLost: 12000, Now: time.Unix(10, 0)})
	if b.state != bbrProbeBWDown {
		t.Fatal("state", b.state, "want ProbeBW_DOWN")
	}
	if b.cwnd > b.inflightLongterm {
		t.Fatal("window", b.cwnd, "above the lowered inflight_longterm", b.inflightLongterm)
	}
	if b.pacingRate >= 1e6 {
		t.Fatal("pacing rate", b.pacingRate, "still probing")
	}
}

// An ACK reporting new CE marks is a loss event, noted with that ACK's
// deliveries, without starting a recovery epoch.
func TestBBRTreatsCEAsLossEvent(t *testing.T) {
	b := testBBR()
	b.OnACK(ACKEvent{Rate: RateSample{NewlyAcked: 1200, TotalDelivered: 50000, NewCE: 1200, CE: 1200}, Now: time.Unix(2, 0)})
	if !b.lossInRound || b.lossEventsInRound != 1 || b.lossRoundDelivered != 50000 {
		t.Fatal("CE not a loss event at delivered 50000:", b.lossInRound, b.lossEventsInRound, b.lossRoundDelivered)
	}
	if b.inRecovery {
		t.Fatal("CE started recovery")
	}
}

// Startup ends on loss with a queue behind it, or on more loss than random
// loss gives. An ACK the peer held back shows no queue, and a few packets
// can lose a large share by chance.
func TestBBRStartupLossExit(t *testing.T) {
	const base = 100 * time.Millisecond
	for _, tc := range []struct {
		name           string
		rtt, held      time.Duration
		inflight, lost uint64 // packets
		exit           bool
	}{
		{"queue", 120 * time.Millisecond, 0, 300, 15, true},
		{"held ACK", 120 * time.Millisecond, 19 * time.Millisecond, 300, 15, false},
		{"queue and held ACK", 140 * time.Millisecond, 20 * time.Millisecond, 300, 15, true},
		{"no queue", base, 0, 300, 15, false},
		{"over random loss", base, 0, 3000, 600, true},
		{"few packets", base, 0, 35, 7, false},
		{"most of a few packets", base, 0, 35, 12, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testBBR()
			start := time.Unix(1, 0)
			b.delivered = 100000
			b.baseline.noteRTT(base)
			for i := range bbrStartupFullLossCnt {
				b.OnLoss(LossEvent{Lost: []Packet{{Number: uint64(i), Bytes: 1200, InFlight: true}}, TotalLost: uint64(i+1) * 1200, TotalDelivered: b.delivered, Now: start})
			}
			b.OnACK(ACKEvent{Acked: []Packet{{SentAt: start.Add(-time.Millisecond), Bytes: 1200, InFlight: true}},
				Rate:   RateSample{NewlyAcked: 1200, PriorDelivered: b.delivered, TotalDelivered: b.delivered + 1200, Lost: tc.lost * 1200, InFlight: tc.inflight * 1200, RTT: tc.rtt, ACKDelay: tc.held},
				Flight: 100000, Now: start.Add(tc.rtt)})
			if b.fullBwReached != tc.exit {
				t.Fatalf("Startup ended: %v, want %v", b.fullBwReached, tc.exit)
			}
		})
	}
}

// Startup exits when CE marks, as losses would, exceed the loss threshold
// over a round with enough loss events, though marks start no recovery.
func TestBBRStartupExitsOnHighCE(t *testing.T) {
	b := testBBR()
	start := time.Unix(1, 0)
	b.delivered = 100000
	for i := range bbrStartupFullLossCnt + 1 {
		prior := uint64(50000)
		if i == bbrStartupFullLossCnt {
			// The ACK that starts the next loss round.
			prior = 100000 + uint64(i)*1200
		}
		total := 100000 + uint64(i+1)*1200
		b.OnACK(ACKEvent{Acked: []Packet{{SentAt: start, Bytes: 1200, InFlight: true}},
			Rate:   RateSample{NewlyAcked: 1200, PriorDelivered: prior, TotalDelivered: total, NewCE: 1200, CE: uint64(i+1) * 1200, InFlight: 120000, RTT: 50 * time.Millisecond},
			Flight: 100000, Now: start.Add(time.Duration(i) * time.Millisecond)})
	}
	if !b.fullBwReached || b.state == bbrStartup {
		t.Fatal("Startup didn't exit on high CE, state", b.state)
	}
}

// CE marks over the loss threshold end a bandwidth probe, as losses do.
func TestBBRProbeEndsOnHighCE(t *testing.T) {
	b := testBBR()
	b.fullBwReached, b.bw, b.minRTT, b.pacingRate = true, 1e6, 100*time.Millisecond, 1.25e6
	b.startProbeBWUp(RateSample{})
	b.checkProbeLoss = true
	b.cwnd, b.inflightLongterm = 200000, 200000
	b.OnACK(ACKEvent{Acked: []Packet{{SentAt: time.Unix(10, 0), Bytes: 1200, InFlight: true}},
		Rate:   RateSample{NewlyAcked: 1200, TotalDelivered: 1200, NewCE: 5400, CE: 5400, InFlight: 180000, RTT: 100 * time.Millisecond},
		Flight: 100000, Now: time.Unix(10, 0).Add(100 * time.Millisecond)})
	// The same ACK's cycle update may move on from ProbeBW_DOWN; the long-term
	// model must not raise the bound back to this packet's 180000 in flight.
	if b.state == bbrProbeBWUp || b.inflightLongterm >= 180000 {
		t.Fatal("probe didn't end on 3% CE: state", b.state, "inflight_longterm", b.inflightLongterm)
	}
}

// Losses and marks since a lost packet was sent together cross the loss
// threshold, though neither alone does.
func TestBBRLostPacketCountsCE(t *testing.T) {
	b := testBBR()
	b.fullBwReached, b.bw, b.minRTT = true, 1e6, 100*time.Millisecond
	b.startProbeBWUp(RateSample{})
	b.checkProbeLoss = true
	b.cwnd, b.inflightLongterm = 200000, 200000
	// 1% lost and 1.5% marked of the 120000 in flight when it was sent.
	b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 1200, InFlight: true, Delivery: DeliveryState{InFlight: 120000}}}, TotalLost: 1200, TotalCE: 1800, Now: time.Unix(10, 0)})
	if b.state != bbrProbeBWDown {
		t.Fatal("2.5% lost and marked didn't end the probe, state", b.state)
	}
}

// One ACK that both detects losses and reports marks is one loss event; an
// ACK reporting marks for packets no longer in flight still is one.
func TestBBRCountsOneLossEventPerACK(t *testing.T) {
	b := testBBR()
	now := time.Unix(10, 0)
	// Delivered past the ACK's packet, so the ACK stays in the loss round.
	b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 1200, InFlight: true}}, TotalLost: 1200, TotalDelivered: 50000, Now: now})
	b.OnACK(ACKEvent{Acked: []Packet{{SentAt: now, Bytes: 1200, InFlight: true}}, Rate: RateSample{NewlyAcked: 1200, TotalDelivered: 51200, NewCE: 1200, CE: 1200}, Lost: true, Now: now})
	if b.lossEventsInRound != 1 {
		t.Fatal("loss and marks on one ACK counted", b.lossEventsInRound, "loss events")
	}
	// Another ACK at the same instant, with no loss of its own, reports
	// marks: a second event.
	b.OnACK(ACKEvent{Acked: []Packet{{SentAt: now, Bytes: 1200, InFlight: true}}, Rate: RateSample{NewlyAcked: 1200, TotalDelivered: 52400, NewCE: 1200, CE: 2400}, Now: now})
	if b.lossEventsInRound != 2 {
		t.Fatal("marks on a second ACK at the same instant counted", b.lossEventsInRound, "loss events in all, want 2")
	}
	// A timer-detected loss, then an ACK whose detection finds only packets
	// not in flight: its marks are a new event.
	b = testBBR()
	b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 1200, InFlight: true}}, TotalLost: 1200, TotalDelivered: 50000, Now: now})
	b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 50}}, TotalLost: 1200, TotalDelivered: 50000, Now: now})
	b.OnACK(ACKEvent{Acked: []Packet{{SentAt: now, Bytes: 1200, InFlight: true}}, Rate: RateSample{NewlyAcked: 1200, TotalDelivered: 51200, NewCE: 1200, CE: 1200}, Lost: true, Now: now})
	if b.lossEventsInRound != 2 {
		t.Fatal("marks after a timer loss counted", b.lossEventsInRound, "loss events in all, want 2")
	}
}

// Persistent congestion resets BBR as for a new path, from the minimum
// window, and a later ACK doesn't restore the pre-collapse window.
func TestBBRPersistentCongestionResetsModel(t *testing.T) {
	b := testBBR()
	start := time.Unix(1, 0)
	b.maxBw, b.bw, b.fullBwReached, b.cwnd = 12.5e6, 12.5e6, true, 1_000_000
	b.state = bbrProbeBWCruise
	b.OnLoss(LossEvent{Lost: []Packet{{Bytes: 1200, InFlight: true}}, TotalLost: 1200, Flight: 0, Now: start})
	b.OnPersistentCongestion()
	if b.state != bbrStartup || b.fullBwReached || b.maxBw != 0 || b.cwnd != b.minPipeCwnd() {
		t.Fatalf("after persistent congestion: state %d, full bw %t, max bw %v, cwnd %d", b.state, b.fullBwReached, b.maxBw, b.cwnd)
	}
	later := start.Add(time.Second)
	b.OnACK(ACKEvent{Acked: []Packet{{SentAt: later, Bytes: 1200, InFlight: true}}, Rate: RateSample{NewlyAcked: 1200, TotalDelivered: 1200, RTT: 50 * time.Millisecond}, Flight: 0, Now: later.Add(50 * time.Millisecond)})
	if b.cwnd > 100000 {
		t.Fatal("pre-collapse window restored:", b.cwnd)
	}
	// It grows from the minimum window, not back to the initial one.
	if b.cwnd >= b.initialWindow {
		t.Fatal("window", b.cwnd, "restored to the initial", b.initialWindow, "after persistent congestion")
	}
}

// The max_bw filter remembers the current and previous ProbeBW cycles: a
// sample is gone once two cycles have passed without a higher one.
func TestBBRMaxBwFilterHoldsTwoCycles(t *testing.T) {
	b := testBBR()
	b.updateMaxBw(RateSample{Valid: true, Rate: 1000})
	b.advanceMaxBwFilter()
	b.updateMaxBw(RateSample{Valid: true, Rate: 400})
	if b.maxBw != 1000 {
		t.Fatal("previous cycle's max forgotten after one cycle:", b.maxBw)
	}
	b.advanceMaxBwFilter()
	b.updateMaxBw(RateSample{Valid: true, Rate: 300})
	if b.maxBw != 400 {
		t.Fatal("max", b.maxBw, "after two cycles, want the previous cycle's 400")
	}
}

// Startup paces from its window while the bandwidth estimate lags it, and
// slower as soon as a queue or congestion shows. The rate never enters the
// model, and never applies to Careful Resume's jump.
func TestBBRStartupPacesFromWindow(t *testing.T) {
	const rtt = 100 * time.Millisecond
	for _, tc := range []struct {
		name  string
		setup func(*BBR)
		want  float64 // windows a round trip
	}{
		{"starting", func(*BBR) {}, 2},
		{"queue", func(b *BBR) { b.lastRTT = 2 * rtt }, 1},
		{"after congestion", func(b *BBR) { b.congestionSeen = true }, 0},
		{"bandwidth found", func(b *BBR) { b.fullBwReached = true }, 0},
		{"draining", func(b *BBR) { b.enterDrain() }, 0},
		{"restarted", func(b *BBR) { b.restartStartup(); b.bw, b.pacingRate = 1000, 1000 }, 0},
		{"after ProbeRTT", func(b *BBR) { b.exitProbeRTT(time.Unix(105, 0)) }, 0},
		{"no RTT", func(b *BBR) { b.hasSeenRTT = false }, 0},
		{"resumed jump", func(b *BBR) { b.cr.phase, b.cr.jump = crUnvalidated, 1e6 }, 0},
		{"jump timed out", func(b *BBR) { b.cr.phase, b.cr.jump = crOff, 1e6 }, 0},
	} {
		b := testBBR()
		b.hasSeenRTT, b.minRTT, b.lastRTT, b.cwnd = true, rtt, rtt, 1e6
		b.bw, b.pacingRate = 1000, 1000
		b.setPacingRate()
		if got := b.PacingRate(); got != 20e6 {
			t.Fatalf("%s: paced at %d before, want 20 MB/s", tc.name, got)
		}
		tc.setup(b)
		b.setPacingRate()
		if got := float64(b.PacingRate()) * rtt.Seconds() / 1e6; math.Abs(got-tc.want) > 0.001 {
			t.Errorf("%s: paced %.4f windows a round trip, want %v", tc.name, got, tc.want)
		}
		if b.pacingRate > 1e4 {
			t.Errorf("%s: the model's rate rose to %.0f", tc.name, b.pacingRate)
		}
	}
}

// Cruising leaves room for other flows once congestion since Startup shows
// there may be some, and until then uses the whole in-flight limit.
func TestBBRHeadroomNeedsCongestion(t *testing.T) {
	for _, state := range []bbrState{bbrProbeBWCruise, bbrProbeRTT} {
		for shared, want := range map[bool]uint64{false: 100_000, true: 85_000} {
			b := cruising(time.Unix(100, 0))
			b.state, b.cwnd, b.shared = state, 1_000_000, shared
			b.boundCwndForModel()
			if b.cwnd != want {
				t.Fatalf("state %d, shared %v: window %d, want %d", state, shared, b.cwnd, want)
			}
		}
	}
	if b := NewBBR(1200); b.inflightWithHeadroom() != bbrInfinity {
		t.Fatal("an unset limit bounds the window")
	}
}

// What shows that other flows may be on the path: a packet sent since Startup
// that is lost or marked, in whatever state and however likely by chance, and
// persistent congestion, whose reset otherwise starts the model over. So may
// a rise in the path's rate: another flow may have left.
// Startup's own losses, a lost MTU probe and a new path don't.
func TestBBRSharedPathSignals(t *testing.T) {
	now := time.Unix(100, 0)
	lose := func(b *BBR, p Packet) {
		p.Bytes, p.InFlight = 1200, true
		b.OnLoss(LossEvent{Now: now, Lost: []Packet{p}, Flight: 50_000, TotalDelivered: 1_000_000, TotalLost: 1200})
	}
	mark := func(b *BBR, acked ...Packet) {
		b.OnACK(ACKEvent{Now: now, Acked: acked, Flight: 50_000, Rate: RateSample{NewlyAcked: 1200, TotalDelivered: 1_001_200, NewCE: 1200, CE: 1200, InFlight: 50_000}})
	}
	before := Packet{SentAt: now.Add(-2 * time.Second), InFlight: true, ECN: ECT0}
	since := Packet{SentAt: now, InFlight: true, ECN: ECT0}
	for _, tc := range []struct {
		name string
		do   func(*BBR)
		want bool
	}{
		{"nothing", func(*BBR) {}, false},
		{"Startup's loss", func(b *BBR) { lose(b, before) }, false},
		{"an MTU probe", func(b *BBR) { lose(b, Packet{SentAt: now, MTUProbe: true}) }, false},
		{"loss while cruising", func(b *BBR) { lose(b, since) }, true},
		{"loss as a probe ends", func(b *BBR) { b.state = bbrProbeBWUp; lose(b, since); b.startProbeBWDown() }, true},
		{"loss taken for chance", func(b *BBR) { b.baseline.rate = 0.1; lose(b, since) }, true},
		{"marks in Drain", func(b *BBR) { b.state, b.startupDoneAt = bbrDrain, time.Time{}; mark(b, since) }, false},
		{"Startup's marks, late", func(b *BBR) { mark(b, before) }, false},
		{"Startup's marks, with a later ACK-only packet", func(b *BBR) { mark(b, before, Packet{SentAt: now, ECN: ECT0}) }, false},
		{"Startup's marks, with a later unmarkable packet", func(b *BBR) { mark(b, before, Packet{SentAt: now, InFlight: true}) }, false},
		{"a marked MTU probe", func(b *BBR) { mark(b, Packet{SentAt: now, InFlight: true, ECN: ECT0, MTUProbe: true}) }, true},
		{"marks while probing", func(b *BBR) { b.state = bbrProbeBWUp; mark(b, since) }, true},
		{"a rise in the path's rate", func(b *BBR) { b.restartStartup() }, true},
		{"persistent congestion", func(b *BBR) { b.OnPersistentCongestion() }, true},
		{"a new path", func(b *BBR) { b.shared = true; b.Reset(1200) }, false},
	} {
		b := cruising(now)
		b.startupDoneAt = now.Add(-time.Second)
		tc.do(b)
		if b.shared != tc.want {
			t.Errorf("%s: shared %v, want %v", tc.name, b.shared, tc.want)
		}
	}
}

// The first loss since Startup brings the headroom back at once, without
// waiting for an ACK: a timer can detect it, and sends may follow.
func TestBBRLossBringsHeadroomBack(t *testing.T) {
	now := time.Unix(100, 0)
	b := cruising(now)
	b.startupDoneAt, b.cwnd = now.Add(-time.Second), b.inflightLongterm
	b.OnLoss(LossEvent{Now: now, Lost: []Packet{{SentAt: now, Bytes: 1200, InFlight: true}}, Flight: 50_000, TotalDelivered: 1_000_000, TotalLost: 1200})
	if want := b.inflightWithHeadroom(); b.cwnd != want || want >= b.inflightLongterm {
		t.Fatal("window", b.cwnd, "after the loss, want", want)
	}
}

// Behind a small buffer, which Startup overflows, a new connection uses the
// link before its first bandwidth probe is due. Always leaving headroom used
// 67% of it here.
func TestBBRUsesSmallBufferLinkEarly(t *testing.T) {
	const rate, d = 100e6, 1500 * time.Millisecond
	used := 0.0
	seeds := []uint64{3, 7, 11}
	for _, seed := range seeds {
		b := newBBRFlow(seed)().(*BBR)
		res := simulate(t, b, bufferedLink(rate, 40*time.Millisecond, 0.1), d, nil)
		if b.inflightLongterm == bbrInfinity {
			t.Fatal("Startup didn't overflow the buffer")
		}
		used += float64(res.delivered) * 8 / d.Seconds() / rate / float64(len(seeds))
	}
	t.Logf("used %.1f%% of the link", 100*used)
	if used < 0.72 {
		t.Fatalf("used %.1f%% of the link, want at least 72%%", 100*used)
	}
}
