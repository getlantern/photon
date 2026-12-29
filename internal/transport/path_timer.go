package transport

import (
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

func (c *Conn) armPathRecovery(id uint64, now time.Time) {
	state := c.multipath.path(id)
	if state == nil || state.application == nil {
		return
	}
	if state.application.routeBlocked || c.multipath.abandonment(id) != nil {
		state.application.armStale = true
		return
	}
	_, peer := state.sendingID()
	c.armApplication(state.application, len(peer.cid), now)
	state.application.armStale = false
}

// armApplication arms app's timer, given the length of the peer CID it sends
// to: none can be sent to without one.
func (c *Conn) armApplication(app *pathApplication, cid int, now time.Time) {
	blocked := cid == 0 || !app.budget.CanSend(1+cid+4+16+1)
	app.armedBeside = c.avoided(app)
	cutOff := mayHoldPTO(app.timer, app.sent) && c.cutOff()
	app.arm(now, time.Duration(c.peerParams.MaxAckDelay)*time.Millisecond, blocked, cutOff, app.armedBeside)
}

// cutOffPTOs is how many PTOs in a row mean that a path isn't answering. One or
// two follow an ordinary loss of the last packets sent.
const cutOffPTOs = 3

// mayHoldPTO reports whether a path with this timer and ledger isn't answering
// and has room for held probes. Held through repeated outages, with nothing
// acknowledged, they must leave room for those that back off: without any, the
// path would never probe again.
func mayHoldPTO(timer *recovery.Timer, sent *recovery.Sent) bool {
	return timer.Backoff() >= cutOffPTOs && sent.Outstanding(recovery.Application) < maxSentPackets+probeHeadroom/2
}

// noteCutOff arms every path again when c has become cut off or no longer is,
// which changes all their deadlines, not only that of the path whose PTO or
// ACK it was.
func (c *Conn) noteCutOff(now time.Time) {
	cutOff := c.cutOff()
	if cutOff == c.wasCutOff {
		return
	}
	c.wasCutOff = cutOff
	for id, state := range c.multipath.all() {
		// A path with a probe waiting, or no route, isn't armed.
		if !cutOff && state.application != nil {
			state.application.timer.EndOutage()
		}
		c.armPathRecovery(id, now)
	}
}

// cutOff reports whether none of c's paths is answering: each that could carry
// data has had cutOffPTOs since it last made progress. A path with nothing in
// flight hasn't, and may be fine.
func (c *Conn) cutOff() bool {
	for id, state := range c.multipath.all() {
		app := state.application
		if app == nil || !state.usable() || c.multipath.abandonment(id) != nil || (id != 0 && app.validation.state != PathValidated) {
			continue
		}
		if app.timer.Backoff() < cutOffPTOs {
			return false
		}
	}
	return true
}

// markArmsStale makes every path's next packet arm its recovery timer.
func (c *Conn) markArmsStale() {
	for _, state := range c.multipath.all() {
		if state.application != nil {
			state.application.armStale = true
		}
	}
}

// multipathRecoveryDeadline observes prepared paths without moving their timers.
// Connection idle/key retirement and path validation have separate deadlines.
func (c *Conn) multipathRecoveryDeadline() time.Time {
	var at time.Time
	if c.multipath == nil {
		return at
	}
	for id, state := range c.multipath.all() {
		if state.application == nil || state.application.routeBlocked || c.multipath.abandonment(id) != nil {
			continue
		}
		app := state.application
		for _, candidate := range []time.Time{app.timer.Deadline(), app.pacingAt, app.mtuProbeDeadline(), app.mtuRaiseDeadline()} {
			if !candidate.IsZero() && (at.IsZero() || candidate.Before(at)) {
				at = candidate
			}
		}
	}
	return at
}

// expireMultipathRecovery consumes due per-path loss/PTO timers. The owner
// drains nextMultipathPacket afterward; actual probe sends restart PTO.
// It must refresh amplification credit before calling this method.
func (c *Conn) expireMultipathRecovery(now time.Time) error {
	if err := c.check(); err != nil {
		return err
	}
	if c.multipath == nil || !c.confirmed {
		return ErrHandshakeUnconfirmed
	}
	maxDelay := time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
	for id, state := range c.multipath.all() {
		if state.application == nil || state.application.routeBlocked || c.multipath.abandonment(id) != nil {
			continue
		}
		app := state.application
		app.expireMTUProbe(now)
		app.expireMTURaise(now)
		if !app.pacingAt.IsZero() && !now.Before(app.pacingAt) {
			app.pacingAt = time.Time{}
		}
		c.armPathRecovery(id, now)
		event, due := app.timer.Expire(app.sent, now)
		if !due {
			continue
		}
		if !event.Probe {
			c.loss.lost(event.Lost)
			app.noteMTULoss(event.Lost)
			if app.observeMTUBlackhole(nil, event.Lost, now) {
				c.multipath.forgetMTU(app)
			}
			app.updateMTURaise(now)
			app.congestion.OnLoss(recovery.LossEvent{Lost: event.Lost, TotalLost: app.sent.LostBytes(), TotalDelivered: app.sent.DeliveredBytes(), TotalCE: app.sent.CEBytes(), Flight: app.sent.BytesInFlight, Now: now})
			if len(event.Lost) > 0 && app.sent.PersistentCongestion(maxDelay) {
				app.congestion.OnPersistentCongestion()
				app.sent.RTT.OnPersistentCongestion()
			}
			c.recordLost(applicationSpace, event.Lost, true, id)
			if c.metricsPath(id) {
				c.recordMetrics(app.sent.RTT, app.congestion.Window(), app.sent.BytesInFlight)
			}
			c.requeuePathLoss(id, app, event.Lost)
			c.armPathRecovery(id, now)
			continue
		}
		if c.avoided(app) {
			c.dropStale(app, now)
		}
		if err := c.queuePathProbe(id); err != nil {
			return c.fail(err)
		}
		app.probePending = true
		c.multipath.rescueDue = c.multipath.rescueDue || app.silent()
	}
	c.noteCutOff(now)
	return nil
}

// keptProbes is how many of an avoided path's packets in flight always stay
// tracked: enough that losing them shows how long the path was dead.
const keptProbes = 16

// dropStale stops tracking what app, an avoided path, sent before its last
// probes and that needs no repair: PINGs, and what was moved to another path
// (rescueSilentPath). With nothing acknowledged, a long outage's probes would
// otherwise fill the ledger, and then none could go.
func (c *Conn) dropStale(app *pathApplication, now time.Time) {
	s := app.space
	last, ok := app.sent.ForgetBefore(recovery.Application, now.Add(-recovery.MaxBesidePTO), keptProbes, func(pn uint64) bool {
		item := s.sent.get(pn)
		if item == nil {
			app.withdrawMTUProbe(pn)
			return true
		}
		if visitSendLeaves(item, func(part *sendItem) bool { return !expendable(part.frame) && !s.movedOff(pn, part) }) {
			return false
		}
		visitSendLeaves(item, func(part *sendItem) bool {
			if expendable(part.frame) {
				// Perhaps its last packet, so nothing would return its charge.
				c.unqueue(part.bytes)
				part.bytes = 0
			}
			return false
		})
		s.sent.remove(pn)
		return true
	})
	if !ok {
		return
	}
	for pn := range s.untracked {
		if pn < last {
			s.sent.remove(pn)
			delete(s.untracked, pn)
		}
	}
}

// expendable reports whether a frame's loss needs no repair.
func expendable(frame wire.Frame) bool {
	_, ping := frame.(wire.PingFrame)
	return ping
}

func (c *Conn) queuePathProbe(id uint64) error {
	state := c.multipath.path(id)
	app := state.application
	if app.hasPathResponse() {
		return nil
	}
	if app.mtuNeedsValidation && app.validation.state != PathValidationFailed {
		if app.validation.state != PathValidating {
			return c.validateMultipathPath(id)
		}
		if app.mtuChallenge == nil && len(app.validation.probes) < 3 {
			return c.queueChallengeOnPath(id)
		}
		return nil
	}
	eligible := func(item *sendItem) bool {
		if item.acked || c.blocksCIDAdvertisement(item.frame) || !wire.AckEliciting(item.frame) {
			return false
		}
		if (id != 0 || app.mtuNeedsValidation) && app.validation.state != PathValidated {
			switch item.frame.(type) {
			case wire.StreamFrame, wire.DatagramFrame:
				return false
			}
		}
		b, err := item.frame.Append(nil)
		_, peer := state.sendingID()
		size := 1 + len(peer.cid) + 4 + len(b) + 16
		return err == nil && size <= 1200 && app.budget.CanSend(size)
	}
	var chosen *sendItem
	// An avoided path gets a PING: another resends its data. The same one each
	// time, and charged nothing, so that a full send buffer can't refuse it.
	probeOnly := c.avoided(app)
	for _, item := range app.space.queue {
		if _, ping := item.frame.(wire.PingFrame); probeOnly && !ping {
			continue
		}
		if eligible(item) {
			chosen = item
			break
		}
	}
	if chosen == nil {
		oldest := ^uint64(0)
		for pn, item := range app.space.sent.all() {
			if pn < oldest {
				visitSendLeaves(item, func(part *sendItem) bool {
					if _, ping := part.frame.(wire.PingFrame); probeOnly && !ping {
						return false
					}
					if !part.queued && eligible(part) {
						chosen, oldest = part, pn
						return true
					}
					return false
				})
			}
		}
	}
	if chosen == nil && probeOnly {
		chosen = &sendItem{frame: wire.PingFrame{}, queued: true}
		app.space.appendQueue(chosen)
	}
	if chosen == nil {
		if err := c.queueFrameOnPath(id, wire.PingFrame{}); err != nil {
			return err
		}
		chosen = app.space.queue[len(app.space.queue)-1]
	}
	queue := app.space.queue[:0]
	for _, item := range app.space.queue {
		if item != chosen {
			queue = append(queue, item)
		}
	}
	app.space.queue = queue
	app.space.appendQueue(nil)
	queue = app.space.queue
	copy(queue[1:], queue[:len(queue)-1])
	queue[0] = chosen
	// A probe is a copy of its own: the first loss of another must queue
	// data again, or the probe's loss would find nothing left in flight.
	chosen.queued, chosen.reinjected = true, false
	app.space.queue = queue
	app.space.uniformTail = nil // reordered: choose afresh (prioritizeStreams)
	return nil
}
