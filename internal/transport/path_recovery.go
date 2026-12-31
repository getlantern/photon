package transport

import (
	"errors"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// pathApplication owns a path's application packet-number, ACK, loss, RTT,
// congestion and PTO state. Initial/Handshake remain connection-level spaces.
// TLS keys and AEAD usage limits remain shared across paths. The owner maps
// reliable frames to (path ID, packet number), including cross-path retransmits.
type pathApplication struct {
	rescued      bool              // avoided as of the last rescueSilentPaths
	heard        time.Time         // when the last packet came in on it
	dataAt       time.Time         // when data last came in, until notePathData sends a PING for it
	returnedAt   time.Time         // when notePathData last probed it for data coming in while silent
	ackScratch   []recovery.Packet // backs each ACK's Acked (Sent.OnACKInto)
	routeBlocked bool              // source publication/capacity wakeup, not a pacing deadline
	// armStale marks the recovery timer as possibly behind its inputs: an
	// arm was suppressed (armPathRecovery), or a connection-ID change may
	// have changed whether the path can send. A completed arm clears it;
	// while set, no packet skips the arm (handleBoundMultipathData).
	armStale         bool
	lastSentDatagram bool // latest committed packet; no payload retained
	// reinjectFrom holds, for each path this one has been a source of tail
	// reinjection for, the lowest packet number nextReinjectedData has yet
	// to consider for it. Whether a packet qualifies depends on the target
	// (its RTT and payload limit), so one target's rejection can't skip it
	// for another.
	reinjectFrom []reinjectCursor

	candidateChallenges  *Received
	candidateCIDControls *Received
	retireRepeats        []retireRepeat
	controlResponses     pathResponseQueue
	mtuChallenge         *wire.PathChallengeFrame // one bounded baseline control slot
	mtuNeedsValidation   bool                     // fallback requires fresh expanded path validation
	mtuBlackhole         mtuBlackholeState
	mtuRaiseAt           time.Time  // delayed upward recheck after a completed lower search
	mtuTimeoutAt         time.Time  // discovery ACK wait; independent of recovery loss
	mtuNextProbe         time.Time  // minimum spacing for staged discovery sends
	mtuPausedUntil       time.Time  // no MTU probe goes before this (pauseMTUProbes)
	mtu                  *mtuSearch // nil until discovery is explicitly enabled by the owner
	mtuTooBig            int        // ICMP Packet Too Big messages that lowered the search
	// Fixed per-path response slot transferred from a committed migration.
	migrationResponse *wire.PathResponseFrame
	migration         *migrationSelection
	// Locally initiated candidates: staged (AddPath) ones share with each
	// other and with at most one automatic or preferred-address migration.
	localMigrations []*migrationCandidate
	network         *pathTuple
	// peerProbes limits what the peer's migration probes make the path send.
	peerProbes   probePace
	probePending bool
	// responseRoom keeps room in the congestion window for PATH_RESPONSEs, after
	// this client moved and until the server acknowledges something sent since.
	responseRoom bool
	// left holds the tuples this client moved from most recently, for packets
	// the server sent there before it followed (takesLate). leftFor is the old
	// path's share of that wait, and probedRTT what this path's probe took, for a
	// next move before the first RTT sample (leftWait).
	// movedPN is the first packet number sent since the last move.
	left        []leftTuple
	leftFor     time.Duration
	probedRTT   time.Duration
	movedPN     uint64
	armedBeside bool // the timer was last armed as avoided
	evacuated   bool // sent items have surviving owners; the map only serves late ACKs
	pacingAt    time.Time
	validation  *pathValidation
	budget      *Amplification
	keyNumbers  keyPhaseNumbers
	space       *numberSpace
	sent        *recovery.Sent
	congestion  recovery.Controller
	timer       *recovery.Timer
	pacer       *recovery.Pacer
}

// leftTuple is one a client moved from, and until when it takes packets there.
type leftTuple struct {
	tuple pathTuple
	until time.Time
}

// maxLeftTuples bounds the tuples a client moving time and again listens on.
const maxLeftTuples = 4

// leave notes that the path moves from its tuple at now. The server may not have
// followed an earlier move yet, so may send to those tuples as long.
func (a *pathApplication) leave(until, now time.Time) {
	last := until
	for _, l := range a.left {
		if l.tuple == *a.network && l.until.After(last) {
			last = l.until // left before, for longer
		}
	}
	a.left = slices.DeleteFunc(a.left, func(l leftTuple) bool { return l.tuple == *a.network || !now.Before(l.until) })
	if len(a.left) == maxLeftTuples {
		a.left = slices.Delete(a.left, 0, 1)
	}
	for i := range a.left {
		if a.left[i].until.Before(until) {
			a.left[i].until = until
		}
	}
	a.left = append(a.left, leftTuple{*a.network, last})
	a.movedPN = a.space.nextPN
}

// takesLate reports whether tuple is one this client moved from so recently
// that packets may still be on their way there: the server sends to it until it
// follows.
func (a *pathApplication) takesLate(tuple pathTuple, now time.Time) bool {
	for _, l := range a.left {
		if l.tuple == tuple {
			return now.Before(l.until)
		}
	}
	return false
}

// responseRoomBytes fits the answers to two challenges, each in a datagram
// padded to 1200 bytes: one for the probe before a move, one for the move.
const responseRoomBytes = 2 * 1200

// windowAllows reports whether the congestion window has room for a packet,
// which holds a PATH_RESPONSE if response is set. A server may send its ACKs to
// the address the client left until it has validated the new one. If data
// filled the new window first, the answer to the server's challenge would wait
// for those ACKs, and they for it, until a PTO.
func (a *pathApplication) windowAllows(size int, inFlight, probe, response bool) bool {
	flight := a.sent.BytesInFlight
	if a.responseRoom && !response {
		flight += responseRoomBytes
	}
	return a.congestion.CanSend(flight, size, inFlight, probe)
}

// probing reports whether a's next packet may be a PTO's probe. A PTO's second
// waits while a checks its packet size again: its challenges are few.
func (a *pathApplication) probing() bool {
	return a.probePending || a.space.extraProbe && !a.mtuNeedsValidation
}

func newPathApplication(algorithm recovery.Algorithm) *pathApplication {
	received, _ := NewReceived(128)
	sent, _ := recovery.NewSent(maxSentPackets + probeHeadroom)
	congestion, _ := recovery.NewController(algorithm, 1200)
	return &pathApplication{validation: new(pathValidation), budget: new(Amplification), space: &numberSpace{received: received}, sent: sent, congestion: congestion, timer: new(recovery.Timer), pacer: new(recovery.Pacer)}
}

// application allocates packet state only once the owner initiates/accepts a
// network path, never merely because a CID or status frame arrived. The owner
// must enforce client-only initiation and perform network address validation.
func (p *pathCIDs) application(id uint64) (*pathApplication, error) {
	if p.abandonment(id) != nil {
		return nil, errPathAbandoned
	}
	s := p.path(id)
	if s == nil {
		return nil, errors.New("quic: no CID state for application path")
	}
	if s.application == nil {
		s.application = newPathApplication(p.congestionControl)
	}
	return s.application, nil
}

func (a *pathApplication) recordSent(packet recovery.Packet) error {
	if packet.Number != a.space.nextPN {
		return errors.New("quic: incorrect path packet number")
	}
	sent := recovery.SentEvent{Bytes: packet.Bytes, Flight: a.sent.BytesInFlight, AppLimited: a.sent.AppLimited(), Now: packet.SentAt}
	if err := a.sent.OnSent(recovery.Application, packet); err != nil {
		return err
	}
	if packet.InFlight {
		a.congestion.OnPacketSent(sent)
	}
	a.space.nextPN++
	a.space.sentAny = true
	a.space.largestSent = packet.Number
	return nil
}

// ack borrows receive state only for immediate serialized packet encoding.
func (a *pathApplication) ack(id uint64, now time.Time, exponent uint8) (wire.PathAckFrame, error) {
	f, err := a.space.received.ackView(now, exponent)
	return wire.PathAckFrame{PathID: id, AckFrame: f}, err
}

// receiveACK uses the ACK's path ID, not the path carrying the ACK packet.
// A base ACK always names path zero. Existing abandoned paths still accept late
// ACKs during retention; ACKs after disposal are silently ignored.
func (p *pathCIDs) receiveACK(frame wire.Frame, now time.Time, exponent uint8, maxDelay time.Duration, limited bool) (recovery.Events, error) {
	var id uint64
	var ack wire.AckFrame
	switch f := frame.(type) {
	case wire.AckFrame:
		ack = f
	case wire.PathAckFrame:
		id = f.PathID
		ack = f.AckFrame
	default:
		return recovery.Events{}, errors.New("quic: expected ACK frame")
	}
	if id > p.localMax {
		return recovery.Events{}, pathCIDViolation(frame.Type(), "ACK path exceeds advertised maximum")
	}
	if exponent > 20 || maxDelay < 0 {
		return recovery.Events{}, errors.New("quic: invalid peer ACK delay configuration")
	}
	s := p.path(id)
	if s == nil || s.application == nil {
		if p.abandonment(id) != nil {
			return recovery.Events{}, nil
		}
		return recovery.Events{}, pathCIDViolation(frame.Type(), "ACK for path without sent packets")
	}
	a := s.application
	events, err := a.sent.OnACKInto(a.ackScratch, recovery.Application, ack, now, recovery.DecodeACKDelay(ack.Delay, exponent), maxDelay, true)
	a.ackScratch = events.Acked // consumed by this ACK's handling, before the path's next
	if err != nil {
		return recovery.Events{}, pathCIDViolation(frame.Type(), err.Error())
	}
	if len(events.Acked) > 0 {
		a.responseRoom = false // a move forgets what was sent before it
	}
	if a.migration != nil {
		a.migration.acknowledged(ack)
	}
	if a.mtu != nil {
		// Recovery can have discarded a previously lost probe's packet metadata;
		// the bounded search ledger still permits its authenticated late ACK.
		for i := 0; i < a.mtu.attempts; i++ {
			if n := a.mtu.numbers[i]; ack.Acknowledges(n) {
				// A larger probe got through: like any large packet
				// acknowledged, that clears black-hole evidence, even when
				// recovery had already declared it lost.
				if a.mtu.acknowledged(n) {
					a.mtuBlackhole = mtuBlackholeState{floor: max(a.mtuBlackhole.floor, n+1)}
					p.noteMTUConfirmed(a)
				}
				break
			}
		}
		a.blackholeProbeAcknowledged(ack.Acknowledges)
		a.noteMTULoss(events.Lost)
		if len(events.Acked) != 0 {
			a.mtuPausedUntil = time.Time{} // the network is back
		}
		if a.observeMTUBlackhole(events.Acked, events.Lost, now) {
			p.forgetMTU(a)
		}
		a.updateMTURaise(now)
	}
	a.timer.Progress(events, true)
	if len(events.Acked) > 0 {
		a.space.extraProbe = false
	}
	if events.ECNCongestion {
		a.congestion.OnECN(events.ECNSentAt, now)
	}
	a.congestion.OnLoss(recovery.LossEvent{Lost: events.Lost, TotalLost: a.sent.LostBytes(), TotalDelivered: a.sent.DeliveredBytes(), TotalCE: a.sent.CEBytes(), Flight: a.sent.BytesInFlight, RTT: events.Rate.RTT, ACKDelay: events.Rate.ACKDelay, Now: now})
	if len(events.Lost) > 0 && a.sent.PersistentCongestion(maxDelay) {
		a.congestion.OnPersistentCongestion()
		a.sent.RTT.OnPersistentCongestion()
	}
	a.congestion.OnACK(recovery.ACKEvent{Acked: events.Acked, Rate: events.Rate, Limited: limited, Flight: a.sent.BytesInFlight, SmoothedRTT: a.sent.SmoothedRTT(), Lost: len(events.Lost) > 0, Now: now})
	if a.congestion.ForcesAppLimited() {
		a.sent.MarkAppLimited()
	}
	return events, nil
}

// noteMultipathSendIdle marks each path application limited when a send pass
// found nothing to send on it though its window had room (see
// noteBaseSendIdle).
func (c *Conn) noteMultipathSendIdle() {
	if c.multipath == nil {
		return
	}
	for id, state := range c.multipath.all() {
		if app := state.application; app != nil && c.multipath.abandonment(id) == nil && app.sent.BytesInFlight < app.congestion.Window() && !c.pathHasData(id) {
			app.sent.MarkAppLimited()
		}
	}
}

// pathHasData reports whether path id has something it could send: an
// unacknowledged item in its own queue, or data on another path it may borrow
// (mayBorrow, mayLend, borrowable, as nextSharedPathData uses them). Stream
// data is queued on one path and shared, so a path's own queue being empty
// does not make it application limited. The scheduler's transient waits, for
// an owed ACK or the path's own queue, don't count: they pass within a send
// pass and don't leave the window unused.
func (c *Conn) pathHasData(id uint64) bool {
	own := c.multipath.path(id).application
	if own == nil {
		return false
	}
	held := false
	for _, item := range own.space.queue {
		if c.sendable(item) {
			return true
		}
		held = held || !item.acked
	}
	// A path can't borrow from itself (mayLend): a connection's only path
	// has nothing to borrow, and its own queue decides.
	if _, only := c.multipath.only(); only {
		return false
	}
	// nextSharedPathData doesn't borrow onto a non-empty queue. Items held
	// there, such as CID advertisements while forwarding is blocked, keep it
	// non-empty across send passes, so the path can't borrow until they go.
	if held || !c.mayBorrow(id) {
		return false
	}
	for source, state := range c.multipath.all() {
		if !c.mayLend(source, id) {
			continue
		}
		for _, item := range state.application.space.queue {
			if c.borrowable(item, id) {
				return true
			}
		}
	}
	return false
}

// arm runs after send/ACK/credit changes. For post-handshake paths, no Initial
// anti-deadlock timer is needed; path validation probes belong to the owner.
func (a *pathApplication) arm(now time.Time, maxDelay time.Duration, amplificationBlocked, cutOff, beside bool) {
	if a.probePending {
		return // Rearm only after the requested probe actually leaves the sender.
	}
	a.timer.Arm(a.sent, now, recovery.TimerState{Confirmed: true, PeerValidated: true, MaxACKDelay: maxDelay, AmplificationBlocked: amplificationBlocked, CutOff: cutOff, Beside: beside})
}

// receiveReliableACK validates packet recovery first, then completes shared
// frame items and prunes their copies across paths. Completion updates stream
// state and connection-wide queued bytes in the eventual live engine owner.
func (p *pathCIDs) receiveReliableACK(frame wire.Frame, now time.Time, exponent uint8, maxDelay time.Duration, limited bool, complete func(*sendItem) error) (recovery.Events, error) {
	if complete == nil {
		return recovery.Events{}, errors.New("quic: missing reliable ACK completion handler")
	}
	events, err := p.receiveACK(frame, now, exponent, maxDelay, limited)
	if err != nil {
		return events, err
	}
	var id uint64
	var ack wire.AckFrame
	switch f := frame.(type) {
	case wire.AckFrame:
		ack = f
	case wire.PathAckFrame:
		id = f.PathID
		ack = f.AckFrame
	}
	if state := p.path(id); state != nil && state.application != nil {
		if err := acknowledgeItems(state.application.space, ack, events.Acked, complete); err != nil {
			return events, err
		}
	}
	// Other paths' entries for items completed here leave their ledgers as
	// those paths' own ACKs, losses or reclaims reach them.
	return events, nil
}

func (a *pathApplication) noteMTULoss(packets []recovery.Packet) {
	if a.mtu == nil {
		return
	}
	for _, p := range packets {
		if p.MTUProbe {
			a.mtu.lost(p.Number)
		}
	}
}
