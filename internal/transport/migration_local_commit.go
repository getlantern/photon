package transport

import (
	"errors"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// spentMigrationID owns sent CIDs taken from candidates that moved to another
// peer address. It's on no path's candidate list, so the sweep retires them.
var spentMigrationID = new(migrationCandidate)

var errSwitchDuringMigrate = errors.New("quic: a migration is in progress on this path; Switch after it completes")

// leftWait is how long a packet may be on its way to the address app moves from:
// three PTOs. Without an RTT sample since the last move, that comes from the
// probe before it, and is no less than the wait then, since the server may not
// have followed that move.
func (c *Conn) leftWait(app *pathApplication) time.Duration {
	maxDelay := time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
	rtt, least := app.sent.RTT, time.Duration(0)
	if !rtt.Sampled && app.leftFor > 0 {
		least = app.leftFor
		if app.probedRTT == 0 {
			return least
		}
		rtt.Update(app.probedRTT, 0, maxDelay, true)
	}
	app.leftFor = max(least, triple(rtt.PTO(true, true, maxDelay, 0)))
	return app.leftFor
}

// commitLocalMigration runs on the socket owner after reachability validation.
// The owner must retain the registered candidate socket through this transition.
// The bounded candidate response queue transfers without application queue space.
// A preferred-address commit moves staged candidates to the new peer address,
// to validate again from now (RFC 9000, section 9.6.1: the client stops using
// the old server address).
func (c *Conn) commitLocalMigration(id uint64, candidate *migrationCandidate, now time.Time) error {
	if err := c.check(); err != nil {
		return err
	}
	if c.config.Server || !c.confirmed || c.multipath == nil {
		return errMigrationState
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return errMigrationState
	}
	app := state.application
	if !app.ownsLocalMigration(candidate) || candidate.validation.state != PathValidated || app.network == nil || app.space.discarded {
		return errMigrationState
	}
	if c.pendingWrite != nil {
		return errOperationWouldBlock
	}
	// A pending Migrate commits on its own once validated; switching to a
	// staged candidate first would leave it to move the path again.
	if candidate.explicitSwitch && app.pendingMigrate() != nil {
		return errSwitchDuringMigrate
	}
	next := candidate.tuple
	if candidate.preferred {
		if id != 0 || !c.preferredDestination(next.remote) || next == *app.network {
			return errMigrationState
		}
	} else if next.local == app.network.local || next.remote != app.network.remote {
		return errMigrationState
	}
	if !candidate.hasPeerSequence {
		return errMigrationState
	}
	if !state.peer.commitMigrationID(candidate, candidate.peerSequence) {
		return errMigrationState
	}
	if id == 0 {
		c.peerCID = clone(state.peer.active[state.peer.current].cid)
	}
	// The server may follow only after it has validated the new address: the
	// move and its answer cross the new path, with a challenge between them.
	app.leave(now.Add(c.leftWait(app)+2*candidate.rtt), now)
	app.probedRTT = candidate.rtt
	c.noteReinjectSurvivor(app.resetMigrationRecovery())
	app.responseRoom = true
	c.retirePathFrames(app.space, func(frame wire.Frame) bool {
		switch frame.(type) {
		case wire.PathChallengeFrame, wire.PathResponseFrame:
			return true
		}
		return false
	})
	app.network = &next
	*app.budget = candidate.budget
	*app.validation = pathValidation{state: PathValidated}
	app.resetMTU()
	c.multipath.seedMTU(app)
	app.controlResponses = candidate.responseTail
	candidate.responseTail = pathResponseQueue{}
	app.removeLocalMigration(candidate)
	if candidate.preferred {
		pto := c.migrationPTO(app)
		spent := false
		for _, staged := range app.localMigrations {
			if staged.validation.state == PathValidationFailed {
				continue
			}
			staged.repoint(next.remote, now, pto)
			// A CID already sent to the old address can't go to the new one
			// (RFC 9000, section 9.5). Hand it to the retirement sweep; the
			// candidate reserves a fresh one before its next probe.
			if peer, ok := state.peer.migrationID(staged, staged.peerSequence); ok && peer.used {
				peer.reservation = spentMigrationID
				state.peer.setActive(staged.peerSequence, peer)
				staged.hasPeerSequence = false
				spent = true
			}
		}
		if spent {
			// The commit stands either way; on queue pressure, or any other
			// failure, the output pass's sweep retries the retirement.
			_ = c.retireMigrationReservations(id, nil)
		}
	}
	app.migration = nil
	app.migrationResponse = candidate.responsePending
	candidate.responsePending = nil
	candidate.committed = true
	c.publishPathAddress(id, next)
	if id == 0 {
		c.publishRemoteAddress(next.remote)
	}
	// Recovery was reset for the new address: its timer and statistics
	// follow now, not at the next packet, which may skip both.
	c.armPathRecovery(id, now)
	c.publishStatistics()
	return nil
}
