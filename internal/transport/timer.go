package transport

import (
	"cmp"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

func (c *Conn) armTimer(now time.Time) {
	if c.err != nil || c.closed {
		return
	}
	if c.multipath != nil && c.confirmed {
		for id := range c.multipath.all() {
			c.armPathRecovery(id, now)
		}
		return
	}
	maxDelay := 25 * time.Millisecond
	if c.peerParams != nil {
		maxDelay = time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
	}
	// Only an unvalidated server path has an amplification ceiling. Avoid
	// constructing a probe header/payload merely to size it on every ACK/data
	// timer update after validation (or for a client).
	blocked, initialBlocked := false, false
	if c.config.Server && !c.budget.Validated() {
		// The smallest legal probe determines whether credit permits progress.
		space := initialSpace
		if c.writeKeys(handshakeSpace) != nil {
			space = handshakeSpace
		}
		if c.confirmed {
			space = applicationSpace
		}
		blocked = !c.budget.CanSend(c.probeSize(space, wire.PingFrame{}))
		initialBlocked = !c.budget.CanSend(minimumQUICMTU)
	}
	c.timer.Arm(c.recovery, now, recovery.TimerState{
		CutOff:               mayHoldPTO(&c.timer, c.recovery),
		PeerValidated:        c.config.Server || c.handshakeACK || c.confirmed,
		HandshakeKeys:        c.writeKeys(handshakeSpace) != nil,
		Confirmed:            c.confirmed,
		AmplificationBlocked: blocked,
		InitialBlocked:       initialBlocked,
		MaxACKDelay:          maxDelay,
	})
}

func (c *Conn) probeSize(space int, frame wire.Frame) int {
	if space == initialSpace {
		return 1200
	}
	payload, err := frame.Append(nil)
	if err != nil {
		return 65536
	}
	header, err := c.makeHeader(space, c.spaces[space].nextPN, len(payload)+16)
	if err != nil {
		return 65536
	}
	return len(header) + len(payload) + 16
}

// RecoveryDeadline returns the draining deadline, or the earliest loss/PTO,
// idle, keepalive, path validation/retention, delayed application ACK, or
// old-key retirement deadline without moving it. While a foreign write is
// outstanding, only connection lifetime and key-retirement deadlines remain
// eligible: output cannot advance recovery, validation or an ACK until the
// socket result has been consumed. A zero value means no eligible timer is
// armed.
func (c *Conn) RecoveryDeadline() time.Time {
	if c.Closing() {
		return c.closing.deadline()
	}
	if c.Draining() {
		return c.drainUntil
	}
	if c.err != nil || c.closed {
		return time.Time{}
	}
	var at, pacing, path time.Time
	if c.pendingWrite == nil {
		at = c.timer.Deadline()
		pacing, path = c.pacingAt, c.pathValidationDeadline()
	}
	if c.pendingWrite == nil && c.multipath != nil && c.confirmed {
		at = c.multipathRecoveryDeadline()
		pacing = time.Time{} // Included separately for every application path.
		path = c.multipathPathsDeadline()
	}
	if handshake := c.HandshakeDeadline(); !handshake.IsZero() && (at.IsZero() || handshake.Before(at)) {
		at = handshake
	}
	if expiry := c.earlyReadExpiry; !expiry.IsZero() && (at.IsZero() || expiry.Before(at)) {
		at = expiry
	}
	if expiry := c.applicationKeys.previousExpiry; !expiry.IsZero() && (at.IsZero() || expiry.Before(at)) {
		at = expiry
	}
	if keepalive := c.keepAliveDeadline(); c.pendingWrite == nil && !keepalive.IsZero() && (at.IsZero() || keepalive.Before(at)) {
		at = keepalive
	}
	if idle := c.IdleDeadline(); !idle.IsZero() && (at.IsZero() || idle.Before(at)) {
		at = idle
	}
	if !pacing.IsZero() && (at.IsZero() || pacing.Before(at)) {
		at = pacing
	}
	if !path.IsZero() && (at.IsZero() || path.Before(at)) {
		at = path
	}
	if ack := c.ackDeadline(); c.pendingWrite == nil && !ack.IsZero() && (at.IsZero() || ack.Before(at)) {
		at = ack
	}
	if credit := c.streams.creditDueAt; c.pendingWrite == nil && !credit.IsZero() && (at.IsZero() || credit.Before(at)) {
		at = credit
	}
	return at
}

// HandleTimeout processes a due recovery timer. The caller must drain
// NextDatagram after this call (nextMultipathPacket for an attached multipath
// owner); sends rearm PTO using actual transmission time.
func (c *Conn) HandleTimeout(now time.Time) error {
	defer c.publishStatistics()
	if c.Closing() {
		if !now.Before(c.closing.until) {
			c.Close()
		} else {
			c.closing.expire(now)
		}
		return nil
	}
	if c.Draining() {
		if !now.Before(c.drainUntil) {
			c.saveCongestionState()
			c.closed = true
			c.closeQlog()
			c.publishOpenable()
			if c.pendingWrite != nil {
				c.pendingWrite.release()
			}
			c.drainUntil = time.Time{}
			c.peerIDs = nil
			c.localIDs = nil
			c.multipath = nil
		}
		return nil
	}
	if err := c.check(); err != nil {
		return err
	}
	if err := c.checkHandshakeTimeout(now); err != nil {
		return err
	}

	if deadline := c.IdleDeadline(); !deadline.IsZero() && !now.Before(deadline) {
		err := c.fail(ErrIdleTimeout)
		c.Close()
		return err
	}
	c.expirePreviousKeys(now)
	c.expireEarlyKeys(now)
	c.expireACKDelays(now)
	if c.pendingWrite != nil {
		return nil
	}
	if err := c.expireStreamCredit(now); err != nil {
		return err
	}
	if err := c.queueKeepAlive(now); err != nil {
		return err
	}
	if c.multipath != nil && c.confirmed {
		// Resolve validation failure and retention before requesting probes,
		// so a path stopped at this instant cannot acquire another PTO probe.
		if err := c.expireMultipathPaths(now); err != nil {
			return err
		}
		return c.expireMultipathRecovery(now)
	}
	if err := c.expirePathValidation(now); err != nil {
		return err
	}
	unanswered := c.timer.Backoff()
	event, ok := c.timer.Expire(c.recovery, now)
	if !ok {
		return nil
	}
	space := int(event.Space)
	if !event.Probe {
		c.onCongestionLoss(event.Lost, recovery.RateSample{}, now)
		c.recordLost(space, event.Lost, true, noPath)
		c.recordMetrics(c.recovery.RTT, c.congestion.Window(), c.recovery.BytesInFlight)
		c.queueLost(space, event.Lost)
		c.armTimer(now)
		return nil
	}
	c.probeAllowance = c.probeAllowance || space == applicationSpace
	if err := c.queueProbe(space); err != nil {
		return err
	}
	if space != applicationSpace {
		return c.addHandshakeProbe(space)
	}
	c.spaces[space].extraProbe = allowExtraProbe(unanswered)
	return nil
}

// allowExtraProbe reports whether a PTO after this many unanswered in a row may
// send the second probe RFC 9002 section 6.2.4 allows: with one, a lossy link too often drops every try while
// the period doubles. The timer doesn't wait for it, and an ACK cancels it.
// After cutOffPTOs nothing is answering, and more than one probe a PTO would
// only add to an outage.
func allowExtraProbe(unanswered uint32) bool { return unanswered < cutOffPTOs }

// queueProbe puts what a PTO probe of space is to carry at the head of its queue.
func (c *Conn) queueProbe(space int) error {
	s := &c.spaces[space]
	// Prefer queued data, then outstanding data, then PING. Only
	// choose data that fits the current path credit; PTO cannot bypass it.
	eligible := func(item *sendItem) bool {
		return !c.blocksCIDAdvertisement(item.frame) && c.budget.CanSend(c.probeSize(space, item.frame))
	}
	var chosen *sendItem
	var companions []*sendItem
	for _, item := range s.queue {
		if !item.acked && eligible(item) {
			chosen = item
			break
		}
	}
	if chosen == nil {
		if space == applicationSpace {
			chosen, companions = s.nextToProbe(eligible)
		} else {
			chosen = s.oldestSent(eligible)
		}
	}
	if chosen == nil {
		if err := c.enqueue(space, wire.PingFrame{}, 1); err != nil {
			return err
		}
		chosen = s.queue[len(s.queue)-1]
	}
	// Move the probe ahead of data blocked by amplification credit.
	queue := s.queue[:0]
	for _, item := range s.queue {
		if item != chosen {
			queue = append(queue, item)
		}
	}
	s.queue = queue
	s.appendQueue(nil)
	copy(s.queue[1:], s.queue[:len(s.queue)-1])
	s.queue[0] = chosen
	s.uniformTail = nil // reordered: choose afresh (prioritizeStreams)
	chosen.queued = true
	s.queueCompanions(companions)
	return nil
}

// oldestSent returns the eligible item in the oldest packet and not queued again,
// or nil.
func (s *numberSpace) oldestSent(eligible func(*sendItem) bool) (oldest *sendItem) {
	packet := ^uint64(0)
	for pn, item := range s.sent.all() {
		if pn < packet {
			visitSendLeaves(item, func(part *sendItem) bool {
				if !part.queued && eligible(part) {
					oldest, packet = part, pn
					return true
				}
				return false
			})
		}
	}
	return oldest
}

// nextToProbe returns the eligible item an application probe is to resend, or
// nil: the one last sent longest ago, so that probes take up what is in flight
// in turn. Always the one in the oldest packet would resend a single item PTO
// after PTO while the rest waited for an ACK. A PING goes only if no data can.
// companions are the other eligible items last sent in the same packet (a pack),
// which were lost with it if it was: the probe has room for them too.
func (s *numberSpace) nextToProbe(eligible func(*sendItem) bool) (chosen *sendItem, companions []*sendItem) {
	type sending struct {
		pn    uint64
		place int // among the items visited, to keep a pack's in order
	}
	last, visited := make(map[*sendItem]sending, s.sent.len()), 0
	for pn, item := range s.sent.all() {
		visitSendLeaves(item, func(part *sendItem) bool {
			if !part.queued {
				if was, ok := last[part]; !ok || pn >= was.pn {
					last[part] = sending{pn, visited}
				}
				visited++
			}
			return false
		})
	}
	type candidate struct {
		item *sendItem
		ping int
		sending
	}
	turns := make([]candidate, 0, len(last))
	for item, at := range last {
		c := candidate{item: item, sending: at}
		if _, ok := item.frame.(wire.PingFrame); ok {
			c.ping = 1
		}
		turns = append(turns, c)
	}
	slices.SortFunc(turns, func(a, b candidate) int {
		return cmp.Or(cmp.Compare(a.ping, b.ping), cmp.Compare(a.pn, b.pn), cmp.Compare(a.place, b.place))
	})
	// eligible encodes the frame, too much to do for all that is in flight.
	var from candidate
	for _, c := range turns {
		if chosen != nil && (c.pn != from.pn || c.ping != from.ping) {
			break
		}
		if !eligible(c.item) {
			continue
		}
		if chosen == nil {
			chosen, from = c.item, c
		} else {
			companions = append(companions, c.item)
		}
	}
	return chosen, companions
}

// queueCompanions queues a probe's companions right behind it, at the queue's
// head.
func (s *numberSpace) queueCompanions(items []*sendItem) {
	if len(items) == 0 {
		return
	}
	for _, item := range items {
		item.queued, item.reinjected = true, false // as the probe itself
	}
	behind := append([]*sendItem(nil), s.queue[1:]...)
	s.queue = s.queue[:1]
	s.appendQueue(items...)
	s.appendQueue(behind...)
}
