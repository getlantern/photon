package transport

import (
	"errors"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

var errSwitchDuringMigrate = errors.New("quic: a migration is in progress on this path; Switch after it completes")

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
	app.resetMigrationRecovery()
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
	app.controlResponses = candidate.responseTail
	candidate.responseTail = pathResponseQueue{}
	app.removeLocalMigration(candidate)
	if candidate.preferred {
		pto := c.migrationPTO(app)
		for _, staged := range app.localMigrations {
			if staged.validation.state != PathValidationFailed {
				staged.repoint(next.remote, now, pto)
			}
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
	return nil
}
