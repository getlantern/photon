package transport

import (
	"net/netip"
	"time"
)

// resetCandidateOn admits only a locally initiated attempt on local that has
// actually used its still-owned peer CID. A remote probing tuple does not gain
// reset authority.
func (state *pathCIDState) resetCandidateOn(local netip.AddrPort) *migrationCandidate {
	if state.application == nil || state.peer == nil {
		return nil
	}
	candidate := state.application.localMigrationOn(local)
	if candidate == nil || candidate.committed || !candidate.hasPeerSequence || (candidate.validation.state != PathValidating && candidate.validation.state != PathValidated) {
		return nil
	}
	peer, owned := state.peer.migrationID(candidate, candidate.peerSequence)
	if !owned || !peer.used || !peer.hasToken {
		return nil
	}
	return candidate
}

// resetTupleKnown is an owner-side eligibility check. A zero time is permitted
// for routing hints only; final receive checks always enforce candidate expiry.
func (c *Conn) resetTupleKnown(tuple pathTuple, now time.Time) bool {
	if c.multipath == nil {
		return false
	}
	if state, ok := c.multipath.only(); ok {
		return c.resetTupleOn(0, state, tuple, now)
	}
	for id, state := range c.multipath.all() {
		if c.resetTupleOn(id, state, tuple, now) {
			return true
		}
	}
	return false
}

func (c *Conn) resetTupleOn(id uint64, state *pathCIDState, tuple pathTuple, now time.Time) bool {
	if c.multipath.abandonment(id) != nil {
		return false
	}
	app := state.application
	if app != nil && app.network != nil && *app.network == tuple {
		return true
	}
	if c.config.Server {
		return false
	}
	candidate := state.resetCandidateOn(tuple.local)
	return candidate != nil && candidate.tuple == tuple && (candidate.validation.state == PathValidated || now.IsZero() || now.Before(candidate.validation.expires))
}
