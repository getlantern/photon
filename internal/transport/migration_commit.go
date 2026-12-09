package transport

import (
	"slices"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// commitPeerRebinding preserves packet-number and reliable-frame history. Port
// changes retain recovery estimates; IP changes reset the network recovery
// context under RFC 9000 section 9.4. Local-address changes use commitLocalMigration.
func (c *Conn) commitPeerRebinding(id uint64, candidate *migrationCandidate, now time.Time) (bool, error) {
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return false, errMigrationState
	}
	app := state.application
	if app.network == nil || app.migration == nil || candidate == nil || candidate != app.migration.candidate || candidate.validation.state != PathValidated {
		return false, errMigrationState
	}
	if !app.migration.canCommit(candidate) {
		// Reachability proof can arrive before a non-probing nomination.
		// Keep validation without changing CIDs, routing, or recovery.
		return false, nil
	}
	// The path may already send to next, provisionally: the move is from the
	// last validated address.
	old, next := app.migration.validated, candidate.tuple
	ipChanged := old.remote.Addr() != next.remote.Addr()
	preferred := candidate.preferred && c.config.Server && id == 0 && matchesPreferredAddress(c.config.Parameters.PreferredAddress, next.local)
	if next.local.Addr().Is4() != next.remote.Addr().Is4() || (old.local != next.local && !preferred) || (ipChanged && !c.config.allowIPMigration && !preferred) {
		return false, nil
	}
	// The CID the path used on old, which a fresh-CID move leaves there.
	oldSequence := state.peer.current
	if candidate.freshCID {
		if !candidate.hasPeerSequence || !state.peer.commitMigrationID(candidate, candidate.peerSequence) {
			app.migration.candidate = nil
			return false, nil
		}
		if id == 0 {
			c.syncPeerCID()
		}
	}
	// Sending already went to next, provisionally: what the path queued was
	// for next, and stays.
	provisional := app.migration.provisional == candidate
	if _, err := app.migration.commit(candidate); err != nil {
		return false, err
	}
	// next is the validated tuple now, and has the current CID.
	app.migration.unlinked = slices.DeleteFunc(app.migration.unlinked, func(t pathTuple) bool { return t == next })
	if candidate.freshCID {
		// old saw the CID the move leaves behind, not the one it makes
		// current: answers there must not carry that (§9.5).
		app.migration.markUnlinked(old)
	}
	// RFC 9000 §9.3.3: challenge the tuple the peer left, on the CID used
	// there (migration_previous.go). The committing packet may already have
	// rotated the path's current one, so a move on the established CID
	// probes on the one the candidate reused.
	switch {
	case preferred:
		app.migration.previous = nil
	case candidate.freshCID && provisional:
		// The switch started the check, on the old CID: it takes over that
		// CID's retirement now, if it is still running.
		c.adoptFreshPreviousProbe(id, app, old, oldSequence, candidate)
	case candidate.freshCID:
		// The move retires the old CID, sent only to old (§9.5): the probe
		// takes over its reservation, so the retirement waits until the
		// probe ends, or yields it to a migration short of CIDs.
		c.startFreshPreviousProbe(id, app, old, oldSequence, candidate, now)
	case candidate.hasReuseSequence:
		// A provisional switch already started the check, when sending
		// left old: it may even be answered, and sending moves no further.
		if !provisional {
			c.startPreviousProbe(id, app, old, candidate, now)
		}
	default:
		app.migration.previous = nil
	}
	// §9.4: reset on confirming another IP, even after a provisional switch
	// reset it already: answers to challenges from old go there on the
	// path's recovery, so it isn't next's alone.
	if ipChanged || old.local != next.local {
		c.noteReinjectSurvivor(app.resetMigrationRecovery())
	}
	app.network = &next
	c.publishPathAddress(id, next)
	if id == 0 {
		c.publishRemoteAddress(next.remote)
	}
	// Preserve path-zero aliases into the legacy Conn fields.
	*app.budget = candidate.budget
	*app.validation = pathValidation{state: PathValidated}
	// After a provisional switch to another IP the MTU search ran on next
	// alone, from the switch's reset: it keeps what it found.
	if !provisional || !ipChanged {
		app.resetMTU()
		c.multipath.seedMTU(app) // a NAT rebinding keeps the addresses
	} else {
		// The recovery reset above discarded its probes in flight.
		app.dropMTUAttempts()
		app.mtuChallenge = nil
	}
	var carried []wire.PathResponseFrame
	if provisional {
		// What the path holds was for next: its primary answer, which a
		// hand-off may have left there, then its queue.
		if app.migrationResponse != nil {
			carried = append(carried, *app.migrationResponse)
		}
		for i := range app.controlResponses.count {
			carried = append(carried, app.controlResponses.frames[i])
		}
	}
	app.controlResponses = candidate.responseTail
	candidate.responseTail = pathResponseQueue{}
	app.migrationResponse = candidate.responsePending
	candidate.responsePending = nil
	// The candidate's answers are older than the path's; past the reserve
	// they wait in the path's queue, which is next's now.
	for _, f := range carried {
		if app.migrationResponse == nil {
			app.migrationResponse = &f
		} else if !app.controlResponses.push(f) {
			if err := c.queuePathResponse(id, f); err != nil {
				return false, err
			}
		}
	}
	app.space.highestNonProbing = app.migration.highestNonProbing
	app.space.haveNonProbing = app.migration.haveNonProbing
	// Responses queued for the previous tuple must not follow the new binding.
	if !provisional {
		c.retirePathFrames(app.space, func(frame wire.Frame) bool {
			switch frame.(type) {
			case wire.PathChallengeFrame, wire.PathResponseFrame:
				return true
			}
			return false
		})
	}
	return true, nil
}
