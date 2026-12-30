package transport

import (
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// A network can stop carrying packets without any error: a weak signal, or a
// router that lost its uplink. Its path stays open, and data on it would wait
// for a probe to be answered however well another path works. So once a path
// is silent and another isn't, the other gets everything the silent one was
// carrying, and all new output. The silent path's PTO probes are then PINGs.
// It still sends what belongs to it alone, such as path validation, and ACKs
// of what comes in on it. An ACK of a packet not yet declared lost brings it
// back.

// silentPTOs is how many PTOs in a row go unanswered before a path is silent.
// One can follow an ordinary loss or a delayed ACK.
const silentPTOs = 2

func (a *pathApplication) silent() bool { return a.timer.Backoff() >= silentPTOs }

// quietPTOs is how many PTOs after the last data on a path it has gone quiet.
const quietPTOs = 3

// notePathData notes data coming in on path id. A client that only receives has
// nothing in flight, so no PTO shows it that a path has gone silent, and no
// write fails to show that its network is gone. So once a path that was
// bringing data has gone quiet while another brings some, it sends one PING.
//
// Data on a silent path shows that its network is back, but only an ACK shows
// that it carries what we send, and the path's next PTO can be 15 seconds away.
// So it is probed at once, and again each PTO while data comes. One validating
// again after its packet size shrank has few challenges, sent at their own pace.
func (c *Conn) notePathData(id uint64, now time.Time) error {
	if _, only := c.multipath.only(); only {
		return nil
	}
	if app := c.multipath.path(id).application; c.multipath.abandonment(id) == nil && c.avoided(app) && !app.routeBlocked && !app.probePending && !app.mtuNeedsValidation && now.Sub(app.returnedAt) >= c.basePTO(app) {
		app.returnedAt = now
		c.dropStale(app, now) // a full ledger would hold the probe
		if err := c.queuePathProbe(id); err != nil {
			return err
		}
		app.probePending = true
	}
	if c.config.Server {
		return nil // only a client can open a path in place of a lost one
	}
	for other, state := range c.multipath.all() {
		app := state.application
		if app == nil {
			continue
		}
		if other == id {
			app.dataAt = now
			continue
		}
		if app.dataAt.IsZero() || !c.answers(other, state) || now.Sub(app.dataAt) < quietPTOs*c.basePTO(app) {
			continue
		}
		app.dataAt = time.Time{}
		app.space.appendQueue(&sendItem{frame: wire.PingFrame{}, queued: true})
	}
	return nil
}

// basePTO is app's PTO without backoff.
func (c *Conn) basePTO(app *pathApplication) time.Duration {
	return app.sent.RTT.PTO(true, true, c.keepAliveACKDelay(), 0)
}

// answers reports whether path id can be relied on: not silent, proven to
// carry packets, and free to send, which a path moving to another network
// isn't until it gets there.
func (c *Conn) answers(id uint64, state *pathCIDState) bool {
	app := state.application
	if app == nil || c.multipath.abandonment(id) != nil || !state.usable() || app.silent() || app.mtuNeedsValidation || id != 0 && app.validation.state != PathValidated {
		return false
	}
	moving := app.heldMigration()
	return moving == nil || moving.validation.state == PathValidationFailed
}

// controlRank orders paths for frames any of them can carry. After those that
// answer come those proven but held up, by a move or a new check of their
// packet size, then silent and unproven ones.
func (c *Conn) controlRank(id uint64, state *pathCIDState) int {
	app := state.application
	switch {
	case c.answers(id, state):
		return 2
	case !app.silent() && (id == 0 || app.validation.state == PathValidated || app.mtuNeedsValidation):
		return 1
	}
	return 0
}

// answeringPath is the path that takes over from a silent one: the fastest that
// answers, available paths before backups.
func (c *Conn) answeringPath() (best uint64, ok bool) {
	var bestState *pathCIDState
	for id, state := range c.multipath.all() {
		if !c.answers(id, state) {
			continue
		}
		if !ok || !state.backup && bestState.backup || state.backup == bestState.backup && fasterRTT(&state.application.sent.RTT, &bestState.application.sent.RTT) < 0 {
			best, bestState, ok = id, state, true
		}
	}
	return best, ok
}

// avoided reports whether app is silent and another path could carry its
// data. With every path silent, all are used as if none were.
func (c *Conn) avoided(app *pathApplication) bool {
	if !app.silent() {
		return false
	}
	_, ok := c.answeringPath()
	return ok
}

// rescueSilentPaths queues what each avoided path was carrying on a path that
// answers. A PTO leaving a path silent makes that due, and it stays due while
// any path is silent: another may answer, or open, later, and the last path
// left carries everything, silent or not, until then.
func (c *Conn) rescueSilentPaths(now time.Time) {
	p := c.multipath
	p.rescueDue = false
	survivor := false
	for id, state := range p.all() {
		app := state.application
		if app == nil || p.abandonment(id) != nil {
			continue
		}
		if !app.silent() {
			app.rescued = false
			continue
		}
		p.rescueDue = true
		if c.avoided(app) {
			dest, _ := c.answeringPath()
			if !app.rescued && c.config.KeepAlivePeriod != 0 {
				// A keepalive may be waiting on it, or among what it didn't
				// answer, with no other due in time. Uncharged, so that a
				// full send buffer can't keep this one from the other path.
				p.path(dest).application.space.appendQueue(&sendItem{frame: wire.PingFrame{}, queued: true})
			}
			app.rescued = true
			survivor = c.rescueSilentPath(app, dest) || survivor
		} else {
			app.rescued = false
		}
		if app.armedBeside != app.rescued {
			c.armPathRecovery(id, now)
		}
	}
	c.noteReinjectSurvivor(survivor)
}

// rescueSilentPath moves app's output to path dest, or a DATAGRAM too large
// for it to another path that answers. Packets in flight stay so, and an ACK of
// one still completes its data, but its loss queues nothing (movedOff): the
// copy queued or sent elsewhere is the one whose loss is repaired. It reports
// whether that left reinjected data with a single such copy.
func (c *Conn) rescueSilentPath(app *pathApplication, dest uint64) (survivor bool) {
	target := c.multipath.path(dest).application.space
	s := app.space
	kept := s.queue[:0]
	for _, item := range s.queue {
		to := target
		if item.acked || !c.borrowable(item, dest) && !movableControl(item.frame) {
			if to = c.datagramRefuge(item); to == nil {
				kept = append(kept, item)
				continue
			}
		}
		to.appendQueue(item)
	}
	if len(kept) != len(s.queue) {
		clear(s.queue[len(kept):])
		s.queue = kept
		s.uniformTail = nil
	}
	pn, ok := s.sent.first()
	if ok && pn < s.movedBelow {
		pn, ok = s.sent.after(s.movedBelow - 1)
	}
	// Data already reinjected has a copy on some other path, which is left to
	// deliver it if they all answer. A retransmission may have put it in
	// several of this path's packets.
	trusted := c.othersAnswer(app)
	var copied map[*sendItem]bool
	for ; ok; pn, ok = s.sent.after(pn) {
		if _, lost := s.untracked[pn]; lost {
			continue // queued again when it was lost
		}
		visitSendLeaves(s.sent.get(pn), func(part *sendItem) bool {
			switch {
			case part.acked || part.queued || copied[part] || !rescuable(part.frame):
			case part.reinjected && trusted:
				part.reinjected, survivor = false, true
				if copied == nil {
					copied = make(map[*sendItem]bool)
				}
				copied[part] = true
			default:
				part.queued, part.reinjected = true, false
				target.appendQueue(part)
			}
			return false
		})
	}
	s.movedBelow = s.nextPN
	return survivor
}

// othersAnswer reports whether every path but app's answers.
func (c *Conn) othersAnswer(app *pathApplication) bool {
	for id, state := range c.multipath.all() {
		if state.application != nil && state.application != app && c.multipath.abandonment(id) == nil && !c.answers(id, state) {
			return false
		}
	}
	return true
}

// datagramRefuge is the queue of a path that answers and can carry item, a
// DATAGRAM, or nil.
func (c *Conn) datagramRefuge(item *sendItem) *numberSpace {
	if _, ok := item.frame.(wire.DatagramFrame); !ok || item.acked {
		return nil
	}
	for id, state := range c.multipath.all() {
		if c.answers(id, state) && c.borrowable(item, id) {
			return state.application.space
		}
	}
	return nil
}

// movedOff reports whether part, sent in packet pn, was moved to another path
// since (rescueSilentPath).
func (s *numberSpace) movedOff(pn uint64, part *sendItem) bool {
	return pn < s.movedBelow && rescuable(part.frame)
}

// rescuable reports whether a frame in flight is sent again on another path.
func rescuable(frame wire.Frame) bool {
	_, data := frame.(wire.StreamFrame)
	return data || movableControl(frame)
}

// movableControl reports whether a control frame means the same on any path.
func movableControl(frame wire.Frame) bool {
	switch frame.(type) {
	case nil, wire.StreamFrame, wire.DatagramFrame, wire.PingFrame, wire.PathChallengeFrame, wire.PathResponseFrame:
		return false
	}
	return true
}
