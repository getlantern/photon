package recovery

import (
	"math"
	"math/rand/v2"
	"time"
)

// BBR is the BBRv3 congestion controller of draft-ietf-ccwg-bbr-07: it
// models the path's bottleneck bandwidth and minimum RTT, rather than
// treating each loss as congestion, and paces at its bandwidth estimate. Names
// follow the draft so the code can be checked against it; functions carry
// the draft's names in lower case.
//
// Departures from the draft, for QUIC:
//   - Fast Recovery is an epoch that starts with a loss and ends when a packet
//     sent after it is acknowledged, as RFC 9002 section 7.3.2 defines
//     recovery; there is no separate RTO recovery. Persistent congestion
//     (RFC 9002 section 7.6) stands in for the draft's RTO.
//   - QUIC acknowledgments are selective, so C.has_selective_acks is true.
//   - A loss event, for the Startup loss exit, is one loss detection.
//   - The initial pacing rate is recomputed when the first smoothed RTT
//     arrives, as the draft's prose and Linux do; its pseudocode computes it
//     only at init, where a new QUIC path has no RTT and would assume 1 ms.
//   - Persistent congestion resets the controller as for a new path, from
//     BBR's minimum window, rather than restoring the pre-collapse window
//     once recovery ends (RFC 9002 section 7.6.2).
//   - Restarting from idle also clears extra_acked_delivered, as Linux does,
//     so data delivered before the idle period isn't counted as aggregation.
//   - Leaving ProbeRTT on a send, or ending a bandwidth probe on a loss,
//     applies the new state's window bound (and, after a probe, its pacing
//     rate) at once: QUIC can send again before the next ACK.
//   - Spurious loss recovery is not undone (the draft's section 5.5.11): the
//     transport has no signal that a whole recovery episode was spurious.
//   - ECN-CE: the draft requires an ECN-capable sender to treat CE marks as
//     congestion but specifies no response. Marks are answered as loss, as
//     RFC 3168 asks, since a classic AQM marks the packets it would
//     otherwise drop: an ACK reporting new marks is a loss event, marked
//     bytes count with lost ones toward the 2% threshold for the Startup
//     exit (which a round with marks reaches without recovery), and a
//     bandwidth probe checks that threshold on the ACK, as Linux does,
//     since marks belong to no lost packet. Marks start no recovery epoch,
//     since nothing needs retransmitting.
//
// As in draft-07, and unlike earlier BBR versions, recovery doesn't cut the
// window for each loss or conserve packets: it saves the window on entering
// recovery and restores it on leaving, and the loss response is the model's
// (inflight_longterm, bw_shortterm, inflight_shortterm). ProbeRTT starts 5 s
// (bbrProbeRTTInterval) after the latest lower RTT sample or the last
// ProbeRTT, unless an idle restart intervenes; that interval is separate from
// the 10 s window min_rtt is filtered over.
type BBR struct {
	now           time.Time // the current event's time
	smss          uint64    // maximum datagram size
	initialWindow uint64
	cwnd          uint64
	pacingRate    float64 // bytes per second
	rng           *rand.Rand

	state                bbrState
	pacingGain, cwndGain float64
	roundCount           uint64
	roundStart           bool
	nextRoundDelivered   uint64
	idleRestart          bool
	drainStartRound      uint64
	delivered, inflight  uint64 // the path's C.delivered and C.inflight
	// cwndLimited is C.is_cwnd_limited: whether a send filled the window
	// in the last packet-timed round trip. cwndLimitedInRound tracks the
	// current round.
	cwndLimited, cwndLimitedInRound bool
	hasSeenRTT                      bool
	// startupRestarted is whether the connection's first Startup was left and
	// entered again, from ProbeRTT or on a rise, which ends startupWindowRate.
	startupRestarted bool

	bwHi           [2]float64 // max bandwidth in the current and previous ProbeBW cycles
	cycleCount     uint64
	maxBw, bw      float64
	bwShortterm    float64
	bwLatest       float64
	inflightLatest uint64
	minRTT         time.Duration
	// congestionSeen is set by the first loss event and never cleared: it
	// ends the host-dominated gain (bbrHostCwndGain).
	congestionSeen bool
	// shared is whether a loss or mark since Startup has shown that other
	// flows may be on the path. From then on cruising leaves headroom for
	// them (inflightWithHeadroom). Any loss counts, even one the baseline
	// takes for chance: too shallow a buffer to show a queue loses packets
	// to another flow just as chance does. So does a rise in the path's rate
	// (restartStartup): another flow may just have left.
	shared              bool
	minRTTStamp         time.Time
	minRTTExpired       bool
	bdp                 uint64
	extraAcked          uint64
	extraAckedFilter    maxFilter
	extraAckedStart     time.Time
	extraAckedDelivered uint64
	maxInflight         uint64
	inflightLongterm    uint64
	inflightShortterm   uint64

	fullBwReached, fullBwNow bool
	fullBw                   float64
	fullBwCount              int

	baseline lossBaseline
	mini     miniProbe
	cr       carefulResume

	lossRoundDelivered uint64
	lossRoundStart     bool
	// startupDoneAt is when BBR last reached ProbeBW from Startup and Drain,
	// and zero while in them. Congestion that cuts the short-term bounds marks another flow
	// on the path for mini-probes (see miniProbe) only if it struck packets
	// sent since: Startup's overshoot, whose losses can come to light once
	// BBR is cruising, shows its own queue. lostSinceStartup is whether the
	// loss round lost such a packet, and lossRoundAfterStartup whether it
	// began after Startup and Drain, which stands in for ECN-CE marks,
	// reported on ACKs rather than packets.
	startupDoneAt         time.Time
	lostSinceStartup      bool
	lossRoundAfterStartup bool
	lossInRound           bool
	// lossRoundEndedCongested is whether the loss round this ACK ended saw
	// loss or ECN-CE, which its end has cleared from lossInRound and ceInRound.
	lossRoundEndedCongested bool
	ceInRound               bool   // CE marks in the loss round, which no baseline discounts
	shortTermByCE           bool   // CE marks have cut the short-term bounds since their last reset
	lossRoundLost           uint64 // bytes lost in the loss round
	lossRoundFrom           uint64 // delivered bytes as the loss round began
	// lastRTT is the newest sample's networkRTT.
	lastRTT           time.Duration
	lossEventsInRound int
	lossNoted         bool // OnLoss noted a loss event since the last OnACK
	inRecovery        bool
	recoveryStart     time.Time

	bwProbeStopping, checkProbeLoss          bool
	bwProbeUpAcked, probeUpAckedPerInc       uint64
	bwProbeUpRounds                          int
	roundsSinceProbeUp                       uint64
	bwProbeWait                              time.Duration
	cycleStamp                               time.Time
	prevProbeTooHigh, prevProbePrecautionary bool

	// probeRTTMinDelay is the lowest RTT of the current ProbeRTT interval,
	// sampled at probeRTTMinStamp, or since the last ProbeRTT ended if that
	// is later; min_rtt takes it when lower, or when min_rtt's own filter
	// expires (the draft's two-level filter).
	probeRTTMinDelay time.Duration
	probeRTTMinStamp time.Time
	probeRTTExpired  bool

	probeRTTDoneStamp time.Time
	probeRTTRoundDone bool
	probeRTTCwnd      uint64
	priorCwnd         uint64
}

type bbrState uint8

const (
	bbrNone bbrState = iota
	bbrStartup
	bbrDrain
	bbrProbeBWDown
	bbrProbeBWCruise
	bbrProbeBWRefill
	bbrProbeBWUp
	bbrProbeRTT
)

// Constants from draft-ietf-ccwg-bbr-07 section 2 and the summary of control
// behavior in section 5.6.1.
const (
	bbrStartupPacingGain   = 2.77 // 4 * ln(2)
	bbrStartupWindowGain   = 2    // windows a round trip, as in quic-go's slow start
	bbrDrainPacingGain     = 0.5
	bbrDefaultCwndGain     = 2
	bbrPacingMarginPercent = 1
	bbrLossThresh          = 0.02
	bbrBeta                = 0.7
	bbrHeadroom            = 0.15
	bbrExtraAckedFilterLen = 10 // round trips
	bbrMinRTTFilterLen     = 10 * time.Second
	bbrProbeRTTInterval    = 5 * time.Second
	bbrProbeRTTCwndGain    = 0.5
	bbrProbeRTTDuration    = 200 * time.Millisecond
	bbrStartupFullLossCnt  = 6
	bbrInfinity            = math.MaxUint64
)

// NewBBR returns a BBR controller for maxDatagram-byte packets, with the
// same initial window as NewReno.
func NewBBR(maxDatagram uint64) *BBR {
	b := new(BBR)
	b.Reset(maxDatagram)
	return b
}

// Reset is the draft's OnInit, for a new path.
func (b *BBR) Reset(maxDatagram uint64) {
	maxDatagram = min(max(maxDatagram, 1200), 65527)
	rng := b.rng
	if rng == nil {
		rng = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	// A Careful Resume jump that failed, or that a reset cuts short before
	// the path validated it, stays failed on a new path: the state it
	// resumed from must not be saved back (see Resumer).
	failed := b.cr.failed || b.cr.phase == crUnvalidated || b.cr.phase == crRetreat
	*b = BBR{smss: maxDatagram, rng: rng, cr: carefulResume{failed: failed}}
	b.initialWindow = InitialWindow(maxDatagram)
	b.cwnd = b.initialWindow
	b.minRTT = time.Duration(math.MaxInt64)
	b.probeRTTMinDelay = time.Duration(math.MaxInt64)
	b.probeRTTCwnd = bbrInfinity
	b.inflightLongterm = bbrInfinity
	b.probeUpAckedPerInc = bbrInfinity
	b.resetCongestionSignals()
	b.resetShortTermModel()
	b.resetFullBW()
	// InitPacingRate, with no RTT yet: the initial window per millisecond.
	b.pacingRate = bbrStartupPacingGain * float64(b.initialWindow) / time.Millisecond.Seconds()
	b.enterStartup()
}

func (b *BBR) Window() uint64 { return b.cwnd }

// PacingRate is the rate the pacer sends at: the model's, times
// bbrHostPacingGain on a host-dominated path in steady ProbeBW (hostPacing).
func (b *BBR) PacingRate() uint64 {
	if b.hostPacing() {
		return uint64(bbrHostPacingGain * b.pacingRate)
	}
	return uint64(max(b.pacingRate, b.startupWindowRate()))
}

// startupWindowRate is the least Startup paces at, bbrStartupWindowGain
// windows a round trip, or zero when that doesn't apply. This departs from the
// draft, which paces at a multiple of the bandwidth estimate. While each round
// doubles what it sends, the estimate is about a round behind the window, so
// rounds spread out more than they need to and a short transfer ends later.
// The window still bounds what is in flight.
//
// It is for a connection's first Startup alone: when Startup runs again, the
// window already holds twice what the path carried, and the estimate isn't
// behind it. It ends at the first congestion, and a queue lowers it by raising
// the RTT.
// It isn't part of b.pacingRate, which sizes the window (offloadBudget): each
// would then raise the other with no bandwidth measured. A window that Careful
// Resume's jump set is paced as its design bounds.
func (b *BBR) startupWindowRate() float64 {
	if b.state != bbrStartup || b.startupRestarted || b.fullBwReached || b.congestionSeen || !b.hasSeenRTT || b.minRTT == time.Duration(math.MaxInt64) || b.cr.jump > 0 {
		return 0
	}
	return bbrStartupWindowGain * float64(b.cwnd) / max(b.minRTT, b.lastRTT).Seconds()
}

// CanSend allows a packet within the window. Packets not in flight, and
// probes, are always allowed.
func (b *BBR) CanSend(flight uint64, size int, inFlight, probe bool) bool {
	if size < 0 {
		return false
	}
	if !inFlight || probe {
		return true
	}
	return flight <= b.cwnd && uint64(size) <= b.cwnd-flight
}

// at records an event's time. Reset has no clock, so the draft's OnInit
// stamping of the min_rtt window happens at the first event.
func (b *BBR) at(now time.Time) {
	b.now = now
	if b.minRTTStamp.IsZero() {
		b.minRTTStamp = now
		b.probeRTTMinStamp = now
		b.extraAckedStart = now
	}
}

// ForcesAppLimited is true in ProbeRTT, whose reduced window holds the
// sender below what the path can carry (the draft's MarkConnectionAppLimited
// in HandleProbeRTT).
func (b *BBR) ForcesAppLimited() bool { return b.state == bbrProbeRTT }

// OnPacketSent is the draft's OnTransmit: HandleRestartFromIdle. It also
// notes whether this send filled the window.
func (b *BBR) OnPacketSent(e SentEvent) {
	b.at(e.Now)
	if e.Flight+uint64(e.Bytes)+b.smss > b.cwnd {
		b.cwndLimited, b.cwndLimitedInRound = true, true
	}
	if e.Flight == 0 && e.AppLimited {
		b.idleRestart = true
		b.extraAckedStart, b.extraAckedDelivered = e.Now, 0
		if b.inProbeBW() {
			b.setPacingRateWithGain(1)
		} else if b.state == bbrProbeRTT {
			b.checkProbeRTTDone(e.Now)
			// The ACK that would bound the restored window may not come
			// before the next send.
			b.boundCwndForModel()
		}
	}
}

// OnECN does nothing: BBR answers CE marks in OnACK, from the rate
// sample's marked bytes (see BBR).
func (b *BBR) OnECN(sent, now time.Time) {}

// OnPersistentCongestion stands in for the draft's OnEnterRTO, departing
// from it: BBR resets as for a new path, from the minimum window, and starts
// a recovery epoch that only packets sent from now on end.
func (b *BBR) OnPersistentCongestion() {
	// The path stopped delivering for long enough that its model can't be
	// trusted: start over as on a new path, from the minimum window, and
	// don't restore the old one (RFC 9002 section 7.6.2).
	// The reset forgets the loss events so far, the one that led here
	// included, so any marks on the same ACK count as the fresh model's.
	now, inflight := b.now, b.inflight
	// Reset marks a jump that this cuts short failed; in Reconnaissance
	// there was no jump to fail.
	b.Reset(b.smss)
	b.at(now)
	b.inflight = inflight
	b.cwnd = b.minPipeCwnd()
	b.inRecovery, b.recoveryStart = true, now
	// The reset is for the same path, which this congestion proves can be
	// congested: it keeps the draft's gain (bbrHostCwndGain). A new network
	// path, whose reset doesn't come through here, starts without the mark.
	b.congestionSeen = true
	b.shared = true
}

// OnLoss runs HandleLostPacket for each lost in-flight packet, entering Fast
// Recovery if not already in it. One detection is one loss event. MTU probes
// are skipped: their loss is not congestion.
func (b *BBR) OnLoss(e LossEvent) {
	b.at(e.Now)
	b.inflight, b.delivered = e.Flight, e.TotalDelivered
	if e.RTT > 0 {
		// This ACK's, not the last one's, tells whether a queue is behind it.
		b.lastRTT = b.networkRTT(e.RTT, e.ACKDelay)
	}
	var batch uint64
	shared := b.shared
	for _, p := range e.Lost {
		if p.InFlight && !p.MTUProbe {
			batch += uint64(p.Bytes)
			if b.sentSinceStartup(&p) {
				b.lostSinceStartup, b.shared = true, true
			}
		}
	}
	// Whether this detection was a loss event, for the ACK that may follow.
	b.lossNoted = batch > 0
	b.baseline.noteLost(batch)
	b.lossRoundLost += batch
	if batch == 0 {
		return
	}
	if !b.inRecovery {
		// OnEnterFastRecovery.
		b.saveCwnd()
		b.saveStateUponLoss()
		b.inRecovery, b.recoveryStart = true, e.Now
	}
	b.noteLoss()
	state, mini := b.state, b.mini.phase
	if mini != miniOff {
		// Loss ends a mini-probe, as on an ACK.
		b.endMiniProbe()
	}
	// Each packet sees the loss as it stood at its turn: the total before
	// this batch, plus the packets up to and including it.
	lost := e.TotalLost - batch
	for _, p := range e.Lost {
		if !p.InFlight || p.MTUProbe {
			continue
		}
		lost += uint64(p.Bytes)
		b.handleLostPacket(p, lost, e.TotalCE)
	}
	if b.state != state || mini != miniOff || b.shared != shared {
		// A probe or mini-probe ended, or cruising must leave headroom from
		// here on: apply the pacing rate and window that follow now, since a timer-detected loss can be followed by sends
		// with no ACK.
		b.setPacingRate()
		b.boundCwndForModel()
	}
}

// sentSinceStartup reports whether p left after Startup and Drain, so that its
// loss or mark isn't of their making.
func (b *BBR) sentSinceStartup(p *Packet) bool {
	return !b.startupDoneAt.IsZero() && !p.SentAt.Before(b.startupDoneAt)
}

// OnACK is the draft's UpdateOnACK, for an ACK that acknowledged in-flight
// data.
func (b *BBR) OnACK(e ACKEvent) {
	rs := e.Rate
	// A loss this ACK's detection noted makes its marks the same loss event.
	lossNoted := e.Lost && b.lossNoted
	b.lossNoted = false
	if rs.NewlyAcked == 0 {
		return
	}
	b.at(e.Now)
	b.inflight, b.delivered = e.Flight, rs.TotalDelivered
	b.lastRTT = b.networkRTT(rs.RTT, rs.ACKDelay)
	if rs.NewCE > 0 {
		// Marks answered as loss: a loss event, unless this ACK's loss
		// detection already noted one, and for a probe, too much in flight if
		// marks and losses since this packet's send cross the threshold.
		if !lossNoted {
			b.noteLoss()
		}
		b.ceInRound = true
		// The ACK doesn't say which packets were marked: only those NewCE
		// counts, the ECT-marked ones in flight, could be. MTU probes are
		// among them: size can lose a probe, but not mark it.
		for i := range e.Acked {
			if p := &e.Acked[i]; p.InFlight && p.ECN != NotECT && b.sentSinceStartup(p) {
				b.shared = true
			}
		}
		if congested := rs.Lost + rs.CE; b.checkProbeLoss && b.isInflightTooHigh(rs.Lost, rs.CE, rs.InFlight) {
			b.handleInflightTooHigh(rs.AppLimited, b.inflightAtCongestion(min(rs.NewCE, congested), rs.InFlight, rs.Lost, rs.CE))
		}
	}
	if rtt := e.SmoothedRTT; !b.hasSeenRTT && rtt > 0 {
		// InitPacingRate, now that there is an RTT to pace over: the smoothed
		// RTT, which the peer's ACK delay doesn't inflate.
		b.hasSeenRTT = true
		b.pacingRate = bbrStartupPacingGain * float64(b.initialWindow) / rtt.Seconds()
	}
	b.baseline.noteRTT(b.lastRTT)
	// UpdateModelAndState.
	b.updateLatestDeliverySignals(rs)
	b.updateCongestionSignals(rs)
	b.updateACKAggregation(rs, e.Now)
	b.checkFullBWReached(rs)
	b.checkStartupDone(rs)
	b.checkDrainDone()
	b.updateProbeBWCyclePhase(rs, e.Now)
	b.updateMinRTT(rs, e.Now)
	b.checkProbeRTT(rs, e.Now)
	b.noteRoundStartState()
	b.crOnACK(rs)
	b.advanceLatestDeliverySignals(rs)
	b.boundBWForModel()
	// Leaving recovery comes after the model update, which checks whether
	// the ACK arrived in recovery (the Startup loss exit), and before the
	// window is set, which bounds the restored window by the model.
	if b.inRecovery {
		for i := range e.Acked {
			p := &e.Acked[i]
			if p.InFlight && p.SentAt.After(b.recoveryStart) {
				b.inRecovery = false
				b.restoreCwnd()
				break
			}
		}
	}
	// UpdateControlParameters.
	b.setPacingRate()
	b.setCwnd(rs)
	b.crBound()
}

func (b *BBR) minPipeCwnd() uint64 { return 4 * b.smss }

// --- State machine (section 5.3) ---

func (b *BBR) enterStartup() {
	b.state = bbrStartup
	b.startupDoneAt = time.Time{}
	b.pacingGain = bbrStartupPacingGain
	b.cwndGain = bbrDefaultCwndGain
}

func (b *BBR) checkStartupDone(rs RateSample) {
	b.checkStartupHighLoss(rs)
	if b.state == bbrStartup && b.fullBwReached {
		b.enterDrain()
	}
}

func (b *BBR) resetFullBW() {
	b.fullBw = 0
	b.fullBwCount = 0
	b.fullBwNow = false
}

func (b *BBR) checkFullBWReached(rs RateSample) {
	if b.fullBwNow || !b.roundStart || rs.AppLimited || !rs.Valid {
		return
	}
	rate := float64(rs.Rate)
	if rate >= b.fullBw*1.25 {
		b.resetFullBW()
		b.fullBw = rate
		return
	}
	b.fullBwCount++
	b.fullBwNow = b.fullBwCount >= 3
	if b.fullBwNow {
		b.fullBwReached = true
	}
}

func (b *BBR) checkStartupHighLoss(rs RateSample) {
	if b.fullBwReached || !b.lossRoundStart || !b.inRecovery && rs.CE == 0 {
		return
	}
	if b.lossEventsInRound < bbrStartupFullLossCnt {
		return
	}
	// Without a baseline yet, loss ends Startup only with a queue behind it,
	// since random loss shows none, or above any rate the baseline would
	// discount, as an overflowing buffer too shallow to show a queue gives.
	lost := rs.Lost + rs.CE
	if !b.isInflightTooHigh(rs.Lost, rs.CE, rs.InFlight) ||
		rs.CE == 0 && !b.queueing(b.lastRTT) && float64(lost) <= float64(rs.InFlight)*(b.lossByChance(bbrMaxLossBaseline, rs.InFlight)+bbrLossThresh) {
		return
	}
	b.fullBwReached = true
	b.inflightLongterm = max(b.bdp, b.inflightLatest)
}

func (b *BBR) enterDrain() {
	b.state = bbrDrain
	b.pacingGain = bbrDrainPacingGain
	b.cwndGain = bbrDefaultCwndGain
	b.drainStartRound = b.roundCount
}

// checkDrainDone also leaves Drain after three rounds, as the draft's
// CheckDrainDone does, in case Startup overestimated the bandwidth.
func (b *BBR) checkDrainDone() {
	if b.state == bbrDrain && (b.inflight <= b.inflightGain(1) || b.roundCount > b.drainStartRound+3) {
		b.enterProbeBW()
	}
}

func (b *BBR) enterProbeBW() {
	b.cwndGain = bbrDefaultCwndGain
	b.startProbeBWDown()
}

func (b *BBR) inProbeBW() bool {
	return b.state >= bbrProbeBWDown && b.state <= bbrProbeBWUp
}

func (b *BBR) isProbingBW() bool {
	return b.state == bbrStartup || b.state == bbrProbeBWRefill || b.state == bbrProbeBWUp
}

func (b *BBR) startProbeBWDown() {
	if b.startupDoneAt.IsZero() {
		// Every way into ProbeBW, from Drain or a ProbeRTT that interrupted
		// Startup or Drain, on an ACK or a send, passes here.
		b.startupDoneAt = b.now
	}
	b.resetCongestionSignals()
	b.probeUpAckedPerInc = bbrInfinity
	b.pickProbeWait()
	b.cycleStamp = b.now
	b.bwProbeStopping = true
	b.startRound()
	b.state = bbrProbeBWDown
	b.pacingGain, b.cwndGain = 0.9, bbrDefaultCwndGain
}

func (b *BBR) startProbeBWCruise() {
	b.mini = miniProbe{congestedAt: b.mini.congestedAt}
	b.state = bbrProbeBWCruise
	b.pacingGain, b.cwndGain = 1, bbrDefaultCwndGain
}

func (b *BBR) startProbeBWRefill() {
	b.mini = miniProbe{congestedAt: b.mini.congestedAt}
	b.resetShortTermModel()
	b.bwProbeUpRounds = 0
	b.bwProbeUpAcked = 0
	b.prevProbePrecautionary = false
	b.bwProbeStopping = false
	b.startRound()
	b.state = bbrProbeBWRefill
	b.pacingGain, b.cwndGain = 1, bbrDefaultCwndGain
}

func (b *BBR) startProbeBWUp(rs RateSample) {
	b.startRound()
	b.resetFullBW()
	b.fullBw = float64(rs.Rate)
	b.state = bbrProbeBWUp
	b.mini.fromBw, b.mini.maxBw = b.bw, 0
	b.pacingGain, b.cwndGain = 1.25, 2.25
	b.raiseInflightLongtermSlope()
}

func (b *BBR) updateProbeBWCyclePhase(rs RateSample, now time.Time) {
	if !b.fullBwReached {
		return
	}
	if b.adaptLongTermModel(rs) {
		return
	}
	if !b.inProbeBW() {
		return
	}
	switch b.state {
	case bbrProbeBWDown:
		if b.isTimeToProbeBW(now) {
			return
		}
		if b.isTimeToCruise() {
			b.startProbeBWCruise()
		}
	case bbrProbeBWCruise:
		if !b.isTimeToProbeBW(now) {
			b.updateMiniProbe(rs)
		}
	case bbrProbeBWRefill:
		if b.roundStart {
			b.checkProbeLoss = true
			b.startProbeBWUp(rs)
		}
	case bbrProbeBWUp:
		if b.upFoundRise(rs) {
			b.restartStartup()
			return
		}
		if b.isTimeToGoDown(rs) {
			b.prevProbeTooHigh = false
			b.startProbeBWDown()
		}
	}
}

func (b *BBR) isTimeToProbeBW(now time.Time) bool {
	if now.Sub(b.cycleStamp) > b.bwProbeWait || b.isRenoCoexistenceProbeTime() {
		b.startProbeBWRefill()
		return true
	}
	return false
}

// pickProbeWait randomizes how long to wait before probing again: 0 or 1
// rounds, and 2 to 3 seconds.
func (b *BBR) pickProbeWait() {
	b.roundsSinceProbeUp = uint64(b.rng.IntN(2))
	b.bwProbeWait = 2*time.Second + time.Duration(b.rng.Float64()*float64(time.Second))
}

func (b *BBR) isRenoCoexistenceProbeTime() bool {
	renoRounds := b.targetInflight() / b.smss
	return b.roundsSinceProbeUp >= min(renoRounds, 63)
}

func (b *BBR) targetInflight() uint64 { return min(b.bdp, b.cwnd) }

func (b *BBR) isTimeToCruise() bool {
	if b.inflight > b.inflightWithHeadroom() {
		return false
	}
	return b.inflight <= b.inflightGain(1)
}

func (b *BBR) isTimeToGoDown(rs RateSample) bool {
	if b.prevProbeTooHigh && b.inflight >= b.inflightLongterm {
		b.prevProbePrecautionary = true
		return true
	}
	if b.cwndLimited && b.cwnd >= b.inflightLongterm {
		b.resetFullBW()
		b.fullBw = float64(rs.Rate)
	} else if b.fullBwNow {
		return true
	}
	return false
}

// inflightWithHeadroom is what cruising keeps in flight: inflight_longterm
// less the room BBR leaves for other flows. This departs from the draft,
// which always leaves it: until a packet sent since Startup is lost or
// marked, nothing shows that there are other flows. Behind a small buffer
// Startup's own overflow sets inflight_longterm near the BDP, and the room
// left unused then kept a new connection below the link's rate until its
// first probe, seconds later, longer than most downloads. If the limit is too
// high or another flow arrives, the first loss brings the room back for as
// long as the model lasts.
func (b *BBR) inflightWithHeadroom() uint64 {
	if b.inflightLongterm == bbrInfinity || !b.shared {
		return b.inflightLongterm
	}
	headroom := max(b.smss, uint64(bbrHeadroom*float64(b.inflightLongterm)))
	if headroom >= b.inflightLongterm {
		return b.minPipeCwnd()
	}
	return max(b.inflightLongterm-headroom, b.minPipeCwnd())
}

func (b *BBR) raiseInflightLongtermSlope() {
	growth := uint64(1) << b.bwProbeUpRounds
	b.bwProbeUpRounds = min(b.bwProbeUpRounds+1, 30)
	b.probeUpAckedPerInc = max(b.cwnd/growth, b.smss)
}

func (b *BBR) probeInflightLongtermUpward(rs RateSample) {
	if !b.cwndLimited || b.cwnd < b.inflightLongterm {
		return
	}
	b.bwProbeUpAcked += rs.NewlyAcked
	if b.bwProbeUpAcked >= b.probeUpAckedPerInc {
		delta := b.bwProbeUpAcked / b.probeUpAckedPerInc
		b.bwProbeUpAcked -= delta * b.probeUpAckedPerInc
		b.inflightLongterm += delta * b.smss
	}
	if b.roundStart {
		b.raiseInflightLongtermSlope()
	}
}

func (b *BBR) adaptLongTermModel(rs RateSample) bool {
	if b.bwProbeStopping && b.roundStart {
		b.checkProbeLoss = false
		b.bwProbeStopping = false
		if b.inProbeBW() && !rs.AppLimited {
			b.advanceMaxBwFilter()
		}
		if b.inProbeBW() && b.prevProbePrecautionary && !b.prevProbeTooHigh {
			b.startProbeBWRefill()
			return true
		}
	}
	if !b.isInflightTooHigh(rs.Lost, rs.CE, rs.InFlight) {
		if b.inflightLongterm == bbrInfinity {
			return false
		}
		if rs.InFlight > b.inflightLongterm {
			b.inflightLongterm = rs.InFlight
		}
		if b.state == bbrProbeBWUp {
			b.probeInflightLongtermUpward(rs)
		}
	}
	return false
}

// --- ProbeRTT (section 5.3.4) ---

// updateMinRTT keeps the draft's two-level filter. probe_rtt_min_delay is
// the lowest RTT of the current ProbeRTT interval, which expires, and
// starts a ProbeRTT, five seconds after its minimum was sampled or the
// last ProbeRTT ended; min_rtt takes it when it is lower, and when
// min_rtt's own ten-second filter expires. So an expired min_rtt takes the
// lowest RTT of up to five seconds, across the troughs of another flow's
// queue, not the next sample, which a standing queue would inflate. An
// interval minimum equal to min_rtt refreshes it too, where the draft
// needs a lower one: the minimum was seen again, and without the refresh
// it could expire across an ACK gap and give way to a queued sample.
func (b *BBR) updateMinRTT(rs RateSample, now time.Time) {
	b.probeRTTExpired = now.After(b.probeRTTMinStamp.Add(bbrProbeRTTInterval))
	if b.probeRTTExpired {
		b.probeRTTCwnd = b.bdpMultiple(bbrProbeRTTCwndGain)
	}
	if rs.RTT > 0 && (rs.RTT < b.probeRTTMinDelay || b.probeRTTExpired) {
		b.probeRTTMinDelay = rs.RTT
		b.probeRTTMinStamp = now
	}
	b.minRTTExpired = now.After(b.minRTTStamp.Add(bbrMinRTTFilterLen))
	if b.probeRTTMinDelay <= b.minRTT || b.minRTTExpired {
		b.minRTT = b.probeRTTMinDelay
		b.minRTTStamp = b.probeRTTMinStamp
	}
}

func (b *BBR) checkProbeRTT(rs RateSample, now time.Time) {
	if b.state != bbrProbeRTT && b.probeRTTExpired && !b.idleRestart {
		b.saveCwnd()
		b.enterProbeRTT()
		b.probeRTTDoneStamp = time.Time{}
		b.bwProbeStopping = true
		b.startRound()
	}
	if b.state == bbrProbeRTT {
		b.handleProbeRTT(now)
	}
	if rs.Delivered > 0 {
		b.idleRestart = false
	}
}

func (b *BBR) enterProbeRTT() {
	b.mini = miniProbe{congestedAt: b.mini.congestedAt}
	b.state = bbrProbeRTT
	b.pacingGain = 1
	b.cwndGain = bbrProbeRTTCwndGain
}

func (b *BBR) handleProbeRTT(now time.Time) {
	// The owner marks the path application limited when it can't fill the
	// window, which ProbeRTT's reduced window makes so (MarkConnectionAppLimited).
	if b.probeRTTDoneStamp.IsZero() && b.inflight <= b.probeRTTCwndTarget() {
		b.probeRTTDoneStamp = now.Add(bbrProbeRTTDuration)
		b.probeRTTRoundDone = false
		b.startRound()
	} else if !b.probeRTTDoneStamp.IsZero() {
		if b.roundStart {
			b.probeRTTRoundDone = true
		}
		if b.probeRTTRoundDone {
			b.checkProbeRTTDone(now)
		}
	}
}

func (b *BBR) checkProbeRTTDone(now time.Time) {
	if !b.probeRTTDoneStamp.IsZero() && now.After(b.probeRTTDoneStamp) {
		b.probeRTTMinStamp = now
		b.restoreCwnd()
		b.exitProbeRTT(now)
	}
}

func (b *BBR) exitProbeRTT(now time.Time) {
	b.resetShortTermModel()
	if b.fullBwReached {
		b.startProbeBWDown()
		b.startProbeBWCruise()
	} else {
		b.startupRestarted = true
		b.enterStartup()
	}
}

func (b *BBR) probeRTTCwndTarget() uint64 {
	return max(min(b.bdpMultiple(bbrProbeRTTCwndGain), b.probeRTTCwnd), b.minPipeCwnd())
}

// --- Model (section 5.5) ---

func (b *BBR) startRound() { b.nextRoundDelivered = b.delivered }

// noteRoundStartState records, for the loss baseline, whether BBR is quiet
// as a round starts: in ProbeBW_DOWN or CRUISE once the ACK that started it
// has moved the state machine, which can leave for ProbeRTT or a probe.
func (b *BBR) noteRoundStartState() {
	if b.roundStart {
		b.baseline.roundQuiet = b.quietState()
	}
}

func (b *BBR) updateRound(rs RateSample) {
	if rs.PriorDelivered >= b.nextRoundDelivered {
		b.startRound()
		if b.baseline.endRound(b.delivered, b.quietState(), b.queueing) {
			b.dropPreBaselineCuts()
		}
		b.roundCount++
		b.roundsSinceProbeUp++
		b.roundStart = true
		b.cwndLimited, b.cwndLimitedInRound = b.cwndLimitedInRound, false
	} else {
		b.roundStart = false
	}
}

// advanceMaxBwFilter starts a new ProbeBW cycle in the max_bw filter, which
// holds the current and previous cycles' maxima.
func (b *BBR) advanceMaxBwFilter() {
	b.cycleCount++
	b.bwHi[1], b.bwHi[0] = b.bwHi[0], 0
	b.maxBw = max(b.bwHi[0], b.bwHi[1])
}

func (b *BBR) updateMaxBw(rs RateSample) {
	b.updateRound(rs)
	// Drain after a failed jump discards its rates (Careful Resume).
	if !rs.Valid || rs.Rate == 0 || b.cr.phase == crRetreat {
		return
	}
	rate := float64(rs.Rate)
	if rate >= b.maxBw || !rs.AppLimited {
		b.bwHi[0] = max(b.bwHi[0], rate)
		b.maxBw = max(b.bwHi[0], b.bwHi[1])
		b.cr.measured = b.now
	}
}

func (b *BBR) updateACKAggregation(rs RateSample, now time.Time) {
	interval := now.Sub(b.extraAckedStart)
	expected := uint64(b.bw * interval.Seconds())
	if b.extraAckedDelivered <= expected {
		b.extraAckedDelivered = 0
		b.extraAckedStart = now
		expected = 0
	}
	b.extraAckedDelivered += rs.NewlyAcked
	extra := min(b.extraAckedDelivered-expected, b.cwnd)
	window := uint64(1)
	if b.fullBwReached {
		window = bbrExtraAckedFilterLen
	}
	b.extraAcked = uint64(b.extraAckedFilter.update(float64(extra), b.roundCount, window))
}

// --- Responding to loss (section 5.5.10) ---

func (b *BBR) handleInflightTooHigh(appLimited bool, txInFlight uint64) {
	b.prevProbeTooHigh = true
	b.checkProbeLoss = false
	if !appLimited {
		b.inflightLongterm = max(txInFlight, uint64(float64(b.targetInflight())*bbrBeta))
	}
	if b.state == bbrProbeBWUp {
		b.startProbeBWDown()
	}
}

func (b *BBR) noteLoss() {
	b.crCongestion()
	if !b.lossInRound {
		// A new loss round begins here.
		b.lossRoundDelivered = b.delivered
		b.lossRoundFrom = b.delivered
		b.lossRoundAfterStartup = !b.startupDoneAt.IsZero()
		b.saveStateUponLoss()
	}
	b.lossInRound = true
	b.lossEventsInRound++
	b.congestionSeen = true
}

func (b *BBR) handleLostPacket(p Packet, totalLost, totalCE uint64) {
	if !b.checkProbeLoss {
		return
	}
	txInFlight := p.Delivery.InFlight
	// Marks since the packet was sent count with losses (see BBR).
	lost, ce := totalLost-p.Delivery.Lost, totalCE-p.Delivery.CE
	if b.isInflightTooHigh(lost, ce, txInFlight) {
		b.handleInflightTooHigh(p.Delivery.AppLimited, b.inflightAtCongestion(uint64(p.Bytes), txInFlight, lost, ce))
	}
}

// inflightAtLoss estimates the bytes in flight at which losses crossed the
// threshold, within packet p's own bytes.
func inflightAtLoss(size, txInFlight, lost uint64, thresh float64) uint64 {
	inflightPrev := float64(txInFlight) - float64(size)
	lostPrev := float64(lost) - float64(size)
	lostPrefix := (thresh*inflightPrev - lostPrev) / (1 - thresh)
	return uint64(max(inflightPrev+lostPrefix, 0))
}

func (b *BBR) updateLatestDeliverySignals(rs RateSample) {
	b.lossRoundStart = false
	if rs.Valid {
		b.bwLatest = max(b.bwLatest, float64(rs.Rate))
	}
	b.inflightLatest = max(b.inflightLatest, rs.Delivered)
	if rs.PriorDelivered >= b.lossRoundDelivered {
		b.lossRoundDelivered = b.delivered
		b.lossRoundStart = true
	}
}

func (b *BBR) advanceLatestDeliverySignals(rs RateSample) {
	if b.lossRoundStart {
		b.bwLatest = 0
		if rs.Valid {
			b.bwLatest = float64(rs.Rate)
		}
		b.inflightLatest = rs.Delivered
		b.lossEventsInRound = 0
	}
}

func (b *BBR) resetCongestionSignals() {
	b.lossInRound, b.ceInRound, b.lossRoundLost = false, false, 0
	b.lostSinceStartup = false
	b.lossEventsInRound = 0
	b.bwLatest = 0
	b.inflightLatest = 0
}

func (b *BBR) updateCongestionSignals(rs RateSample) {
	b.updateMaxBw(rs)
	if !b.lossRoundStart {
		return
	}
	b.adaptLowerBoundsFromCongestion()
	b.lossRoundEndedCongested = b.lossInRound || b.ceInRound
	b.lossInRound, b.ceInRound, b.lossRoundLost = false, false, 0
	b.lossRoundAfterStartup, b.lostSinceStartup = !b.startupDoneAt.IsZero(), false
}

func (b *BBR) adaptLowerBoundsFromCongestion() {
	if b.isProbingBW() {
		return
	}
	if b.lossInRound && b.roundCongested() {
		// InitLowerBounds.
		if math.IsInf(b.bwShortterm, 1) {
			b.bwShortterm = b.maxBw
		}
		if b.inflightShortterm == bbrInfinity {
			b.inflightShortterm = b.cwnd
		}
		// LossLowerBounds.
		b.bwShortterm = max(b.bwLatest, bbrBeta*b.bwShortterm)
		b.inflightShortterm = max(b.inflightLatest, uint64(bbrBeta*float64(b.inflightShortterm)))
		b.shortTermByCE = b.shortTermByCE || b.ceInRound
		if b.lostSinceStartup || b.ceInRound && b.lossRoundAfterStartup {
			b.mini.congestedAt = b.now
		}
	}
}

func (b *BBR) resetShortTermModel() {
	b.bwShortterm = math.Inf(1)
	b.inflightShortterm = bbrInfinity
	b.shortTermByCE = false
}

// dropPreBaselineCuts runs when the path gets its first baseline. Until
// then, any loss lowered the short-term bounds; now that the loss shows as
// random, those cuts answered it, not congestion, so they go rather than
// wait for the next probe, which a short transfer may never reach. Only
// the first baseline does this, since a policer's comes and goes, and only
// if no CE marks cut the bounds: those are congestion.
func (b *BBR) dropPreBaselineCuts() {
	if !b.shortTermByCE {
		b.resetShortTermModel()
	}
}

func (b *BBR) boundBWForModel() { b.bw = min(b.maxBw, b.bwShortterm) }

// saveStateUponLoss saves the window to restore when recovery ends. The
// draft also saves model state to undo a spurious recovery, which this
// controller doesn't do (see BBR).
func (b *BBR) saveStateUponLoss() {
	b.saveCwnd()
}

// --- Control parameters (section 5.6) ---

func (b *BBR) setPacingRateWithGain(gain float64) {
	rate := gain * b.bw * (100 - bbrPacingMarginPercent) / 100
	if rate > 0 && (b.fullBwReached || rate > b.pacingRate) {
		b.pacingRate = rate
	}
}

func (b *BBR) setPacingRate() { b.setPacingRateWithGain(b.pacingGain) }

func (b *BBR) bdpMultiple(gain float64) uint64 {
	if b.minRTT == time.Duration(math.MaxInt64) {
		return b.initialWindow
	}
	b.bdp = uint64(b.bw * b.minRTT.Seconds())
	return uint64(gain * float64(b.bdp))
}

// bbrOffloadQuanta is the offload budget in send quanta: the draft's
// BBR.offload_budget, three, for what the host holds before a packet leaves
// it. photon held one, so the GSO batch being built, and the batches queued
// on the socket writer (transport's writeQueueDepth, docs/PIPELINED_SENDS.md),
// counted as in flight but not yet sent, filled a window sized from the
// minimum RTT. Three, not one per batch the writer can hold: a larger floor
// can outgrow what a peer can buffer. Nine reached 576 KB on loopback, past a
// receive buffer capped at the system maximum (416 KB in a container), and
// the burst losses that followed cost more than the window gained.
const bbrOffloadQuanta = 3

// offloadBudget is three milliseconds at the pacing rate, from two packets to
// three 64 KB quanta. The multiple applies to the rate, not to the quantum's
// two-packet floor: on a slow link, three floors would be six packets, queue
// at a bottleneck that the host itself never holds. The budget only sets the
// window where it exceeds the gain's multiple of the bandwidth-delay product
// plus ACK aggregation (updateMaxInflight): with the pacing rate near the
// bandwidth and a gain of two, on paths with a minimum RTT under about
// 1.5 ms, where time inside the host dominates. Under a millisecond the gain
// is four until the path shows loss (bbrHostCwndGain), so there the budget
// only sets the window when ACK aggregation is small.
func (b *BBR) offloadBudget() uint64 {
	return min(max(uint64(bbrOffloadQuanta*b.pacingRate*time.Millisecond.Seconds()), 2*b.smss), bbrOffloadQuanta*64*1024)
}

// quantizationBudget adds room for send bursts and for what the host holds
// before sending (offloadBudget).
func (b *BBR) quantizationBudget(inflightCap uint64) uint64 {
	inflightCap = max(inflightCap, b.offloadBudget(), b.minPipeCwnd())
	if b.state == bbrProbeBWUp {
		inflightCap += 2 * b.smss
	}
	return inflightCap
}

// inflightGain is the draft's Inflight(gain).
func (b *BBR) inflightGain(gain float64) uint64 {
	return b.quantizationBudget(b.bdpMultiple(gain))
}

func (b *BBR) updateMaxInflight() {
	gain := b.cwndGain
	if b.hostDominated() {
		gain = max(gain, bbrHostCwndGain)
	}
	b.maxInflight = b.quantizationBudget(b.bdpMultiple(gain) + b.extraAcked)
}

// hostPacing reports a host-dominated path in a phase that paces at or above
// the bandwidth estimate: ProbeBW's Cruise, Refill and Up, at a gain of at
// least one. Startup already
// paces at 2.77 times the estimate; Drain and Down pace below it to drain a
// queue, which doubling would undo; and a Careful Resume jump is paced at
// the rate its design bounds.
func (b *BBR) hostPacing() bool {
	switch b.state {
	case bbrProbeBWCruise, bbrProbeBWRefill, bbrProbeBWUp:
	default:
		return false
	}
	// A phase gain below one, such as the mini-probe's drain round inside
	// Cruise (bbr_mini_probe.go), paces under the estimate to drain a queue.
	return b.hostDominated() && b.pacingGain >= 1 && b.cr.phase != crUnvalidated && b.cr.phase != crRetreat
}

// bbrHostPacingGain paces a host-dominated path at twice the model's rate.
// The model's rate is its bandwidth estimate, and where the endpoints' CPU
// is the bottleneck that estimate is a noisy sample of what they just
// managed: pacing at it kept shaving Bulk on loopback. Doubled, the pacer
// still spreads each 1 ms burst; the window bounds what is in flight. On
// loopback (2026-12-20), twice gave Bulk +1.9% and CPU per byte -2.7%, four
// times +2.2%, no pacing +3.5%; 100 connections were flat in each. As for
// the window, the first loss ends it, and paths of a millisecond or more
// keep the model's rate.
const bbrHostPacingGain = 2

// hostDominated reports a path under bbrHostRTT that hasn't shown congestion,
// outside ProbeRTT: one the hosts' own processing dominates.
func (b *BBR) hostDominated() bool {
	return b.minRTT < bbrHostRTT && b.state != bbrProbeRTT && !b.congestionSeen
}

// bbrHostRTT and bbrHostCwndGain give a path whose minimum RTT is under a
// millisecond the window gain of four, not two, until it shows loss. On such
// a path, loopback or a LAN, the endpoints' own processing (receive bursts,
// ACK decimation, the socket writer's queue) is most of the round trip, and
// it grows with the rate: the minimum RTT, sampled when the endpoints were
// idle, understates what the pipe holds under load, so twice its BDP left
// the window short. On loopback with full-size socket buffers (2026-12-19),
// Bulk tracked the window run to run, from 349 to 714 KiB, and a gain of four
// held every run near the top with no loss.
//
// Loss ends it, for the connection's life: once the controller notes a loss
// event (noteLoss, congestionSeen), the path keeps the draft's gain, whatever
// its model's bounds do after. With a receiver whose socket buffer
// is capped (about 416 KiB in a container without CAP_NET_ADMIN), the larger
// window overflowed that buffer, more than doubling the losses a gain of two
// already had. At a network bottleneck, the extra two BDPs are about two
// milliseconds of queue at that minimum RTT while the bandwidth estimate
// holds, the order of the three the offload budget allows; a path of a
// millisecond or more keeps the draft's gain.
const (
	bbrHostRTT      = time.Millisecond
	bbrHostCwndGain = 4
)

func (b *BBR) saveCwnd() {
	if !b.inRecovery && b.state != bbrProbeRTT {
		b.priorCwnd = b.cwnd
	} else {
		b.priorCwnd = max(b.priorCwnd, b.cwnd)
	}
}

func (b *BBR) restoreCwnd() { b.cwnd = max(b.cwnd, b.priorCwnd) }

func (b *BBR) setCwnd(rs RateSample) {
	b.updateMaxInflight()
	if b.fullBwReached {
		b.cwnd = min(b.cwnd+rs.NewlyAcked, b.maxInflight)
	} else if b.cwnd < b.maxInflight || b.delivered < b.initialWindow {
		b.cwnd += rs.NewlyAcked
	}
	b.cwnd = max(b.cwnd, b.minPipeCwnd())
	if b.state == bbrProbeRTT {
		b.cwnd = min(b.cwnd, b.probeRTTCwndTarget())
	}
	b.boundCwndForModel()
}

func (b *BBR) boundCwndForModel() {
	cap := uint64(bbrInfinity)
	if b.inProbeBW() && b.state != bbrProbeBWCruise || b.mini.phase == miniUp {
		cap = b.inflightLongterm
	} else if b.state == bbrProbeRTT || b.state == bbrProbeBWCruise {
		cap = b.inflightWithHeadroom()
	}
	cap = min(cap, b.inflightShortterm)
	cap = max(cap, b.minPipeCwnd())
	b.cwnd = min(b.cwnd, cap)
}

// maxFilter is a windowed running maximum over the latest window units of
// time, keeping the best, second-best and third-best samples from successive
// subwindows, as Linux's lib/minmax.c does for BBR.
type maxFilter struct {
	s [3]struct {
		t uint64
		v float64
	}
}

func (m *maxFilter) reset(t uint64, v float64) float64 {
	for i := range m.s {
		m.s[i].t, m.s[i].v = t, v
	}
	return v
}

func (m *maxFilter) update(v float64, t, window uint64) float64 {
	if v >= m.s[0].v || t-m.s[2].t > window {
		return m.reset(t, v)
	}
	sample := struct {
		t uint64
		v float64
	}{t, v}
	if v >= m.s[1].v {
		m.s[1], m.s[2] = sample, sample
	} else if v >= m.s[2].v {
		m.s[2] = sample
	}
	dt := t - m.s[0].t
	if dt > window {
		m.s[0], m.s[1], m.s[2] = m.s[1], m.s[2], sample
		if t-m.s[0].t > window {
			m.s[0], m.s[1], m.s[2] = m.s[1], m.s[2], sample
		}
	} else if m.s[1].t == m.s[0].t && dt > window/4 {
		m.s[1], m.s[2] = sample, sample
	} else if m.s[2].t == m.s[1].t && dt > window/2 {
		m.s[2] = sample
	}
	return m.s[0].v
}

var _ Controller = (*BBR)(nil)
