package transport

import (
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// survivingPath selects a prepared context other than the path being stopped.
// Validation and credit are still enforced when its queued packets are sent.
func (c *Conn) survivingPath(exclude uint64) (uint64, bool) {
	if state, ok := c.multipath.only(); ok {
		return 0, exclude != 0 && state.application != nil && c.multipath.abandonment(0) == nil && state.usable()
	}
	var selected uint64
	found, best := false, 0
	for id, state := range c.multipath.all() {
		if id == exclude || state.application == nil || c.multipath.abandonment(id) != nil || !state.usable() {
			continue
		}
		rank := c.controlRank(id, state)
		if !found || rank > best || rank == best && id < selected {
			selected, found, best = id, true, rank
		}
	}
	return selected, found
}

// evacuatePath keeps old sent-packet references for late ACKs while moving
// logical items once. Path-affine probes and obsolete CID advertisements are
// discarded; queued application data keeps its existing memory charge.
func (c *Conn) evacuatePath(id uint64) error {
	state := c.multipath.path(id)
	if state == nil || state.application == nil {
		return nil
	}
	dest, ok := c.survivingPath(id)
	if !ok {
		return &TransportError{Code: 0x10, Reason: "no viable path after abandonment"}
	}
	c.evacuatePathTo(id, dest)
	return nil
}

// evacuatePathTo requires live source/destination contexts, selected by the owner.
func (c *Conn) evacuatePathTo(id, dest uint64) {
	app := c.multipath.path(id).application
	app.migration = nil
	app.localMigrations = nil
	app.migrationResponse = nil
	app.timer.DiscardKeys()
	app.probePending = false
	app.pacingAt = time.Time{}
	destination := c.multipath.path(dest).application.space
	discard := func(item *sendItem) bool {
		switch f := item.frame.(type) {
		case wire.PathChallengeFrame, wire.PathResponseFrame:
			return true
		case wire.NewConnectionIDFrame:
			return c.multipath.abandonment(0) != nil
		case wire.PathNewConnectionIDFrame:
			return c.multipath.abandonment(f.PathID) != nil
		}
		return false
	}
	move := func(item *sendItem) {
		if item.acked {
			return
		}
		if discard(item) {
			item.acked = true
			c.unqueue(item.bytes)
			return
		}
		if !item.queued {
			// Queued to be sent again, it is no copy in flight: the next
			// loss of one must queue it (sendItem.reinjected).
			item.queued, item.reinjected = true, false
			destination.appendQueue(item)
		}
	}
	for _, item := range app.space.queue {
		item.queued = false
		visitSendLeaves(item, func(part *sendItem) bool { move(part); return false })
	}
	app.space.releaseQueue()
	if app.evacuated {
		// A copy already sent on a survivor is unqueued but still outstanding
		// there; only that path's loss detection or PTO may queue it again.
		return
	}
	app.evacuated = true
	for pn, item := range app.space.sent.all() {
		if _, done := app.space.untracked[pn]; done {
			continue // queued again when it was lost
		}
		visitSendLeaves(item, func(part *sendItem) bool {
			if !app.space.movedOff(pn, part) {
				move(part)
			}
			return false
		})
	}
	// The path may have been the last one answering, and those left may have
	// backed off beside it (cutOff). A path's timer doesn't depend on when it
	// is armed. Whatever this path had answered, without it is a new outage.
	c.wasCutOff = c.cutOff()
	for other, state := range c.multipath.all() {
		if state.application != nil {
			state.application.timer.EndOutage()
		}
		c.armPathRecovery(other, c.lastSentAt)
	}
}

func (c *Conn) abandonFailedPath(id uint64) error {
	if c.multipath.abandonment(id) != nil {
		return nil
	}
	dest, ok := c.survivingPath(id)
	if !ok {
		return c.fail(&TransportError{Code: 0x10, Reason: "path validation failed without a surviving path"})
	}
	if err := c.queueFrameOnPath(dest, wire.PathAbandonFrame{PathID: id, ErrorCode: wire.PathAbandonUnstable}); err != nil {
		return c.fail(err)
	}
	if _, err := c.multipath.beginAbandon(id); err != nil {
		return c.fail(err)
	}
	if err := c.evacuatePath(id); err != nil {
		return c.fail(err)
	}
	c.endPath(id, &PathAbandonedError{ErrorCode: wire.PathAbandonUnstable, Err: errPathValidationFailed})
	return nil
}

// expireMultipathPaths services validation and retention. The network owner
// combines this deadline with recovery, connection idle, and key retirement.
func (c *Conn) expireMultipathPaths(now time.Time) error {
	if err := c.check(); err != nil {
		return err
	}
	if c.multipath == nil || !c.confirmed {
		return ErrHandshakeUnconfirmed
	}
	for id, state := range c.multipath.all() {
		if state.application == nil || c.multipath.abandonment(id) != nil {
			continue
		}
		if state.application.migration != nil {
			state.application.migration.expire(now)
			c.settlePeerAddress(id, state.application, now)
		}
		if err := c.expireValidationOnPath(id, now); err != nil {
			return c.fail(err)
		}
		if v := state.application.validation; c.sizeCheckOvertaken(v) {
			v.state = PathValidationFailed
		}
		if state.application.validation.state == PathValidationFailed {
			if err := c.abandonFailedPath(id); err != nil {
				return err
			}
		}
	}
	for id := range c.multipath.all() {
		if c.multipath.abandonment(id) != nil {
			if err := c.evacuatePath(id); err != nil {
				return c.fail(err)
			}
		}
	}
	// All undelivered items are now queued or outstanding on a surviving path;
	// late ACKs could already have completed them. Disposal only removes the
	// old references.
	c.multipath.collectAbandoned(now)
	if err := c.refreshPathLimits(); err != nil {
		return c.fail(err)
	}
	return nil
}

func (c *Conn) multipathPathsDeadline() time.Time {
	var at time.Time
	add := func(t time.Time) {
		if !t.IsZero() && (at.IsZero() || t.Before(at)) {
			at = t
		}
	}
	if c.multipath == nil {
		return at
	}
	for id, state := range c.multipath.all() {
		if a := c.multipath.abandonment(id); a != nil {
			if a.sent && a.received {
				add(a.retainUntil)
			}
			continue
		}
		if state.application == nil {
			continue
		}
		if m := state.application.migration; m != nil && m.candidate != nil && m.candidate.validation.state == PathValidating {
			add(m.candidate.validation.expires)
			add(m.candidate.pacingAt)
			v := &m.candidate.validation
			if !v.pending && len(v.probes) < 3 {
				add(v.next)
			}
		} else if m != nil && m.candidate != nil && m.candidate.responsePending != nil {
			add(m.candidate.pacingAt)
		}
		if m := state.application.migration; m != nil {
			for _, r := range m.responders {
				add(r.validation.expires)
				if r.responsePending != nil {
					add(r.pacingAt)
				}
			}
			if p := m.previous; p != nil && p.validation.state == PathValidating {
				add(p.validation.expires)
				// Held behind queued writes (the drain barrier), a due retry
				// would wake the owner for nothing; the writer wakes it when
				// the connection's last write settles.
				if v := &p.validation; !v.pending && len(v.probes) < 3 && !c.probesHeld() {
					add(v.next)
				}
			}
		}
		for _, candidate := range state.application.localMigrations {
			if candidate.validation.state == PathValidating {
				add(candidate.validation.expires)
				add(candidate.pacingAt)
				if !candidate.validation.pending && len(candidate.validation.probes) < 3 {
					add(candidate.validation.next)
				}
			} else if candidate.validation.state == PathValidated && candidate.responsePending != nil {
				add(candidate.pacingAt)
			}
		}
		v := state.application.validation
		if v.state == PathValidating {
			if c.sizeCheckOvertaken(v) {
				add(v.renewedAt) // due now
			}
			add(v.expires)
			if !v.pending && !state.application.routeBlocked {
				add(v.next)
			}
		} else if v.state == PathValidationFailed {
			add(v.expires) // not given up yet
		}
	}
	return at
}
