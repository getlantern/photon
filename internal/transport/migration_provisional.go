package transport

import (
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// RFC 9000 §9.3: a newer non-probing packet from a new peer address means
// the peer has migrated there, and an endpoint that permits it MUST send to
// that address from then on while it validates it. Until then the address
// gets only its anti-amplification allowance (§9.3.1), and if validation
// fails the endpoint MUST go back to the last validated address (§9.3.2).
// commitPeerRebinding completes the move once the address is validated.
//
// Photon does this for a peer that moves to a new port (a NAT rebinding) or
// a new IP, on the CID it already used or a fresh one. A switch to another
// IP resets recovery and the path's MTU there and then (§9.4), and the
// commit resets recovery again; another such switch soon after waits for
// validation instead, so alternating packets can't keep resetting the path.
// On a fresh CID the path sends there with the CID reserved for that
// address, never the established one (sendingID, §9.5).

// provisionable reports whether c is the nominated candidate sending can
// move to before validation.
func (m *migrationSelection) provisionable(c *migrationCandidate) bool {
	return m.eligible(c) && (!c.freshCID || c.hasPeerSequence)
}

// eligible reports whether c could become provisional, given a CID to send
// there with.
func (m *migrationSelection) eligible(c *migrationCandidate) bool {
	return c != nil && c == m.candidate && !c.preferred && c.tuple.local == m.validated.local && c.validation.state == PathValidating && (!c.requiresNomination || m.candidateNominated)
}

// liftProvisional carries a provisional candidate's lifted amplification
// limit to the path's budget: a response to even a short probe proves the
// address (RFC 9000 §8.2.3), and without the lift ordinary data could keep
// the allowance below the 1200 bytes the full-size probe needs (§8.2.1).
func (m *migrationSelection) liftProvisional(app *pathApplication) {
	if m != nil && m.provisional != nil && m.provisional.budget.Validated() {
		app.budget.Validate()
	}
}

// settlePeerAddress points the path's sending address at the nominated
// candidate, if it may send there before validation, and otherwise at the
// last validated address. While the candidate's address is unvalidated the
// path sends within its amplification budget; the validated budget is kept
// to restore on the way back.
func (c *Conn) settlePeerAddress(id uint64, app *pathApplication, now time.Time) {
	m := app.migration
	if m == nil || app.network == nil {
		return
	}
	peers := c.multipath.path(id).peer
	want := m.candidate
	if p := m.provisional; want != nil && !want.freshCID && p != nil && p.freshCID && want.tuple == p.tuple {
		// A later candidate on the tuple sending goes to on a fresh CID,
		// made by a packet arriving there (the ordinary route, which doesn't
		// compare CIDs): it can't be sent the current one.
		want.freshCID, want.hasReuseSequence = true, false
	}
	if p := m.provisional; want != nil && p != nil && p != want && p.freshCID && want.freshCID && !want.hasPeerSequence && p.tuple == want.tuple {
		// It replaces the candidate sending goes to: it takes over the CID
		// that tuple already has.
		if id, ok := peers.migrationID(p, p.peerSequence); ok {
			id.reservation = want
			peers.setActive(p.peerSequence, id)
			want.peerSequence, want.hasPeerSequence = p.peerSequence, true
			p.hasPeerSequence = false
		}
	}
	revoked := want != nil && want.freshCID && peers.migrationRevoked(want)
	if revoked {
		want.hasPeerSequence = false
	}
	// A move on a fresh CID sends there on a CID of its own (sendingID):
	// it needs its reservation first.
	if m.eligible(want) && want.freshCID && !want.hasPeerSequence {
		if seq, ok := peers.reserveMigrationID(want); ok {
			want.peerSequence, want.hasPeerSequence = seq, true
		}
	}
	if !m.provisionable(want) {
		want = nil
	}
	// Each switch to another IP resets the path's recovery (below), so
	// packets alternating between two IPs, a peer's or an attacker's
	// copies, could keep the window at its initial size. After one, another
	// IP waits for validation for the candidate's lifetime; going back is
	// never held.
	if want != nil && want.tuple.remote.Addr() != m.validated.remote.Addr() && (m.provisional == nil || m.provisional.tuple.remote.Addr() != want.tuple.remote.Addr()) && now.Before(m.ipSwitchHold) {
		want = nil
	}
	if want == m.provisional {
		if want != nil && revoked && id == 0 {
			// The peer retired its CID: another, if any, carries on.
			c.syncPeerCID()
		}
		return
	}
	from, live, leaving := *app.network, *app.budget, m.provisional
	if m.provisional == nil {
		m.validatedBudget = live
	} else {
		// Ordinary sends spent the path's budget: the outgoing candidate's
		// own must not offer that credit again if it is nominated anew.
		m.provisional.budget = live
	}
	tuple, budget := m.validated, m.validatedBudget
	if want != nil {
		tuple, budget = want.tuple, want.budget
	}
	*app.budget = budget
	app.network = &tuple
	m.provisional = want
	if id == 0 {
		c.syncPeerCID()
	}
	if from.remote.Addr() != tuple.remote.Addr() {
		// A new IP is a new network path (RFC 9000 §9.4): its congestion
		// state, RTT and MTU start over, whichever way sending moves, and
		// again at commit (migration_commit.go).
		if want != nil {
			m.ipSwitchHold = now.Add(3 * c.migrationPTO(app))
		}
		c.noteReinjectSurvivor(app.resetMigrationRecovery())
		fallback := app.mtuNeedsValidation
		app.resetMTU()
		c.multipath.seedMTU(app)
		if fallback {
			// A black-hole fallback was revalidating the path, and resetMTU
			// dropped its challenge: restart it, on tuple.
			c.retireChallengesOnPath(id)
			*app.validation = pathValidation{state: PathValidated}
			app.mtuNeedsValidation = true
		}
	}
	if want != nil && from == m.validated {
		// Sending leaves the validated tuple before any commit: challenge it
		// now (RFC 9000 §9.3.3), or a nomination that never completes
		// validation, renewed after each expiry, would keep sending away
		// without the check ever starting.
		c.startPreviousProbe(id, app, m.validated, want, now)
	}
	if leaving != nil && leaving.freshCID {
		m.leftFresh = leaving
	} else if left := m.leftFresh; leaving != nil && left != nil && left.tuple == leaving.tuple {
		// A later move to that tuple on a CID it shares with the validated
		// one: the peer linked them itself (§9.5), so it isn't separate now.
		m.leftFresh = nil
	}
	c.handOffResponses(id, app, from, leaving, live, now)
	c.publishPathAddress(id, tuple)
	if id == 0 {
		c.publishRemoteAddress(tuple.remote)
	}
}

// handOffResponses moves the PATH_RESPONSEs the path has queued, and those of
// the candidate leaving it (nil if sending wasn't provisional), all for
// challenges that came in on from, to a responder answering on from: a
// response MUST go out on the path its challenge arrived on (RFC 9000
// §8.2.2), not follow sending to another address.
func (c *Conn) handOffResponses(id uint64, app *pathApplication, from pathTuple, leaving *migrationCandidate, budget Amplification, now time.Time) {
	var pending []wire.PathResponseFrame
	if leaving != nil && leaving.responsePending != nil {
		pending = append(pending, *leaving.responsePending)
		pending = append(pending, leaving.responseTail.frames[:leaving.responseTail.count]...)
	}
	if app.migrationResponse != nil {
		pending = append(pending, *app.migrationResponse)
	}
	for i := range app.controlResponses.count {
		pending = append(pending, app.controlResponses.frames[i])
	}
	for _, item := range app.space.queue {
		if f, ok := item.frame.(wire.PathResponseFrame); ok && !item.acked {
			pending = append(pending, f)
		}
	}
	if len(pending) == 0 {
		return
	}
	// What no responder on from can hold stays on the path: an answer on
	// another path still validates the peer's (RFC 9000 §8.2.3), and it
	// beats none, since PATH_RESPONSE is never retransmitted.
	r := c.tupleResponder(id, app, from, budget, now)
	if r == nil {
		return
	}
	if leaving != nil && leaving.responsePending != nil {
		// A candidate that goes on as the responder keeps its queue's order.
		leaving.responsePending, leaving.responseTail = nil, pathResponseQueue{}
	}
	moved := map[[8]byte]int{}
	for _, f := range pending {
		if r.queueResponse(f) != nil {
			break
		}
		moved[f.Data]++
	}
	take := func(f wire.PathResponseFrame) bool {
		if moved[f.Data] == 0 {
			return false
		}
		moved[f.Data]--
		return true
	}
	if app.migrationResponse != nil && take(*app.migrationResponse) {
		app.migrationResponse = nil
	}
	kept := pathResponseQueue{}
	for i := range app.controlResponses.count {
		if f := app.controlResponses.frames[i]; !take(f) {
			kept.push(f)
		}
	}
	app.controlResponses = kept
	c.retirePathFrames(app.space, func(f wire.Frame) bool {
		r, ok := f.(wire.PathResponseFrame)
		return ok && take(r)
	})
}

// tupleResponder returns the responder answering on tuple, made if need be
// with budget, the sending budget tuple had: the validated tuple's, or a
// provisional candidate's. The peer used the path's current CID there, so
// the responder answers on it (RFC 9000 §9.5).
func (c *Conn) tupleResponder(id uint64, app *pathApplication, tuple pathTuple, budget Amplification, now time.Time) *migrationCandidate {
	m := app.migration
	// A probe-first candidate kept after sending leaves its address holds
	// that address's budget: it answers there, so one budget is spent.
	if m.candidate != nil && m.candidate.tuple == tuple {
		return m.candidate
	}
	for _, r := range m.responders {
		if r.tuple == tuple {
			return r
		}
	}
	if len(m.responders) >= maxProbeResponders {
		return nil
	}
	r, err := newUncreditedMigrationCandidate(tuple, now, c.migrationPTO(app))
	if err != nil {
		return nil
	}
	r.respondOnly, r.budget = true, budget
	if left := m.leftFresh; left != nil && left.tuple == tuple {
		// Sending left a fresh-CID move's tuple, which has seen only the
		// move's CID: answers go there on that, not the current one
		// (§9.5). The responder takes over its reservation, so needs no
		// spare; once that is gone it takes a spare of its own.
		r.freshCID = true
		peers := c.multipath.path(id).peer
		if held, ok := peers.migrationID(left, left.peerSequence); ok && left.hasPeerSequence {
			held.reservation = r
			peers.setActive(left.peerSequence, held)
			r.peerSequence, r.hasPeerSequence = left.peerSequence, true
			left.hasPeerSequence = false
		}
	} else {
		r.reuseSequence, r.hasReuseSequence = c.multipath.path(id).peer.current, true
	}
	m.responders = append(m.responders, r)
	return r
}

// sendingID returns the peer CID, and its sequence, that the path's ordinary
// packets carry: its current one, except while it sends provisionally to a
// peer that moved on a fresh CID. Then it is the one reserved for that
// address, since the current one went to the validated address only and
// mustn't reach another (RFC 9000 §9.5). If the peer has retired the
// reserved one, the CID is empty and the path sends nothing until sending
// settles back.
func (s *pathCIDState) sendingID() (uint64, peerID) {
	if s.application != nil {
		// A commit makes the candidate's CID current before the candidate
		// stops being provisional.
		if m := s.application.migration; m != nil && m.provisional != nil && m.provisional.freshCID && !(m.provisional.hasPeerSequence && m.provisional.peerSequence == s.peer.current) {
			p := m.provisional
			if !p.hasPeerSequence {
				return 0, peerID{}
			}
			id, ok := s.peer.migrationID(p, p.peerSequence)
			if !ok {
				return p.peerSequence, peerID{}
			}
			return p.peerSequence, id
		}
	}
	return s.peer.current, s.peer.currentID()
}

// syncPeerCID points the connection's path-zero CID, which the base engine's
// packets carry, at what path zero sends with (sendingID).
func (c *Conn) syncPeerCID() {
	if c.multipath != nil {
		if zero := c.multipath.path(0); zero != nil && c.multipath.abandonment(0) == nil {
			_, id := zero.sendingID()
			c.peerCID = clone(id.cid)
			return
		}
	}
	c.peerCID = clone(c.peerIDs.active[c.peerIDs.current].cid)
}

// settleRevoked settles sending on each path that sends provisionally on a
// fresh-CID reservation the peer has just retired, so the path takes another
// or goes back at once, rather than holding its output on an empty CID.
func (c *Conn) settleRevoked(now time.Time) {
	if c.multipath == nil {
		return
	}
	for id, state := range c.multipath.paths {
		app := state.application
		if app == nil || app.migration == nil {
			continue
		}
		if p := app.migration.provisional; p != nil && p.freshCID && state.peer.migrationRevoked(p) {
			c.settlePeerAddress(id, app, now)
		}
	}
}

// usable reports whether the path has a CID to send with, or will once
// sending settles: a provisional reservation the peer has just retired settles
// on another spare or back on the current CID (settleRevoked, which a packet's
// dispatch defers to its end). Gates that judge whether a path can carry
// traffic use this; what a packet carries is always sendingID.
func (s *pathCIDState) usable() bool {
	// Without a provisional fresh-CID move, the path sends with its current
	// ID (sendingID), and that ID having a CID is the whole answer: asked
	// without copying the ID out, as every enqueue and gate asks it.
	if a := s.application; a == nil || a.migration == nil || a.migration.provisional == nil || !a.migration.provisional.freshCID {
		return s.peer.currentHasCID()
	}
	// A provisional fresh-CID move from here on.
	if _, id := s.sendingID(); len(id.cid) != 0 {
		return true
	}
	if len(s.peer.active[s.peer.current].cid) != 0 {
		return true
	}
	for _, id := range s.peer.active {
		if id.reservation == nil && !id.used && len(id.cid) != 0 {
			return true
		}
	}
	return false
}
