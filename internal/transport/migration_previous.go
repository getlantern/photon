package transport

import (
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// RFC 9000 §9.3.3: in response to an apparent migration, an endpoint MUST
// validate the previously active path with PATH_CHALLENGE. An off-path
// attacker forwarding copies of genuine packets can otherwise steer the
// connection through itself: the copies arrive first, and the genuine
// packets are then dropped as duplicates. The challenge draws fresh packets
// from the peer on its real path, and a newer non-probing packet there moves
// the connection back through ordinary migration (migration_receive.go).
//
// The probe never commits anything. It is done when a response arrives on
// any path (§8.2.3) or its three PTOs run out. It goes to an address the
// path no longer sends to, so it is kept off the path's books entirely: its
// packet number is detached (recovery.Sent.Detach), so loss detection,
// RTT, PTO and congestion control never see it; the path's window and pacer
// neither gate nor count it (§9.4); it never joins a GSO batch; and a failed
// write to the old address drops the probe, not the connection.

// probePreviousPath starts the challenge of old, the tuple a peer's
// migration just left, on sequence, the peer CID the path used there. That
// tuple was validated, so the probe isn't held to the amplification limit. A
// probe already under way, of an older tuple, is replaced: each migration
// restarts the check.
//
// A move on a fresh CID is probed on the CID the path used on old, which the
// probe holds back from retirement (startFreshPreviousProbe), taking no
// spare.
func (c *Conn) probePreviousPath(app *pathApplication, old pathTuple, sequence uint64, now time.Time) error {
	probe, err := newUncreditedMigrationCandidate(old, now, c.migrationPTO(app))
	if err != nil {
		return err
	}
	probe.budget.Validate()
	probe.reuseSequence, probe.hasReuseSequence = sequence, true
	app.migration.previous = probe
	return nil
}

// startPreviousProbe starts the check of old, which sending to candidate
// leaves, unless one of it is already under way: a provisional switch starts
// it, and the commit that follows keeps it. The CID is the one the peer used
// on old, which candidate reused; the path's current one may have rotated.
func (c *Conn) startPreviousProbe(id uint64, app *pathApplication, old pathTuple, candidate *migrationCandidate, now time.Time) {
	if p := app.migration.previous; p != nil && p.tuple == old {
		return
	}
	sequence := c.multipath.path(id).peer.current
	if candidate.hasReuseSequence {
		sequence = candidate.reuseSequence
	}
	// It fails only on an invalid time or PTO, which leaves no probe.
	_ = c.probePreviousPath(app, old, sequence, now)
}

// startFreshPreviousProbe starts the check of old after a move on a fresh
// CID, on sequence, the CID the path used there, whose retirement committed's
// commit just staged: the probe holds that reservation instead, and the sweep
// retires it once the probe is over. If the commit staged no retirement of
// it, it isn't the CID old used: the committing packet's retire_prior_to
// retired that, so the peer has left old for good and there is nothing to
// check, as when the peer retires it later (sealPreviousProbe). Probing on
// another CID would send it to old and free it for a new address (§9.5).
func (c *Conn) startFreshPreviousProbe(id uint64, app *pathApplication, old pathTuple, sequence uint64, committed *migrationCandidate, now time.Time) {
	peers := c.multipath.path(id).peer
	held, ok := peers.active[sequence]
	if !ok || len(held.cid) == 0 || !held.used || held.reservation != committed {
		app.migration.previous = nil
		return
	}
	if err := c.probePreviousPath(app, old, sequence, now); err != nil {
		app.migration.previous = nil
		return
	}
	held.reservation = app.migration.previous
	app.migration.previous.freshCID = true // it holds its CID's reservation
	peers.setActive(sequence, held)
	peers.reserved = true
}

// adoptFreshPreviousProbe hands the retirement of the old CID, sequence, which
// committed's commit just staged, to the previous-path probe a provisional
// switch started on it, if that probe still runs. Once answered or expired,
// the sweep retires the CID as committed's commit left it.
func (c *Conn) adoptFreshPreviousProbe(id uint64, app *pathApplication, old pathTuple, sequence uint64, committed *migrationCandidate) {
	probe := app.migration.previous
	if probe == nil || probe.tuple != old || !probe.hasReuseSequence || probe.reuseSequence != sequence {
		return
	}
	peers := c.multipath.path(id).peer
	held, ok := peers.active[sequence]
	if !ok || held.reservation != committed {
		app.migration.previous = nil
		return
	}
	held.reservation = probe
	probe.freshCID = true
	peers.setActive(sequence, held)
	peers.reserved = true
}

// yieldPrevious ends the previous-path probe if it holds a CID reservation, so
// a migration short of CIDs can have the peer replace it: a migration under
// way matters more than the check of the path the peer left. It reports
// whether it ended one.
func (m *migrationSelection) yieldPrevious(peers *peerIDs) bool {
	if m == nil || m.previous == nil {
		return false
	}
	for _, id := range peers.active {
		if id.reservation == m.previous {
			m.previous = nil
			return true
		}
	}
	return false
}

// previousDue reports whether the previous-path probe has a challenge to send
// at now. Batching asks with the time it builds packets at, so the answer
// can't go stale between the check and the packet.
func (m *migrationSelection) previousDue(now time.Time) bool {
	if m == nil || m.previous == nil {
		return false
	}
	v := &m.previous.validation
	if v.state != PathValidating || !now.Before(v.expires) {
		return false
	}
	return v.pending || (len(v.probes) < 3 && (v.next.IsZero() || !now.Before(v.next)))
}

// previousResponse ends the previous-path probe on a matching response,
// whatever path it arrives on (RFC 9000 §8.2.3).
func (m *migrationSelection) previousResponse(frame wire.PathResponseFrame, now time.Time) {
	if m != nil && m.previous != nil && m.previous.responseProof(frame, now) {
		m.previous = nil
	}
}

// previousResponse ends any path's previous-path probe that frame answers:
// an answer may come on any path (RFC 9000 §8.2.3), under any path ID.
func (c *Conn) previousResponse(frame wire.PathResponseFrame, now time.Time) {
	for _, state := range c.multipath.all() {
		if state.application != nil {
			state.application.migration.previousResponse(frame, now)
		}
	}
}

// sealPreviousProbe builds the previous-path probe's next challenge, if one is
// due. It touches nothing of the path's but its packet numbers.
func (c *Conn) sealPreviousProbe(id uint64, now time.Time) ([]byte, pathTuple, error) {
	state := c.multipath.path(id)
	app := state.application
	probe := app.migration.previous
	if c.pendingWrite != nil || !app.migration.previousDue(now) {
		return nil, pathTuple{}, nil
	}
	peer, ok := state.peer.active[probe.reuseSequence]
	// A probe after a fresh-CID move sends only the CID it holds: if it
	// lost the reservation, the CID may now be bound for another address.
	if !ok || len(peer.cid) == 0 || (probe.freshCID && peer.reservation != probe) {
		// The peer retired the CID it used there, so it has left that
		// tuple for good: nothing is left to check.
		app.migration.previous = nil
		return nil, pathTuple{}, nil
	}
	challenge, ready, err := probe.challenge(now)
	if err != nil || !ready {
		return nil, pathTuple{}, err
	}
	if c.packetRoutes != nil && !c.packetRoutes.reserve(probe.tuple) {
		return nil, pathTuple{}, nil
	}
	pn := app.space.nextPN
	if pn >= wire.MaxVarint {
		return nil, pathTuple{}, c.exhaustPacketNumbers()
	}
	out, err := c.sealProbeDatagram(id, peer.cid, []wire.Frame{challenge}, minimumQUICMTU, pn, now)
	if err != nil || out == nil {
		return nil, pathTuple{}, err
	}
	if err := probe.sent(challenge, len(out), now); err != nil {
		return nil, pathTuple{}, c.fail(err)
	}
	if err := app.detachPacketNumber(pn); err != nil {
		return nil, pathTuple{}, c.fail(err)
	}
	app.migration.previousPN = pn
	// Sent to old, the CID is linked to it: never to be freed for another
	// address (§9.5).
	if !peer.used {
		peer.used = true
		state.peer.setActive(probe.reuseSequence, peer)
	}
	c.sentTotals.emitted(len(out))
	c.publishStatistics()
	return out, probe.tuple, nil
}

// detachPacketNumber consumes pn, the path's next packet number, for a packet
// sent to another address (recovery.Sent.Detach).
func (a *pathApplication) detachPacketNumber(pn uint64) error {
	detached, err := a.sent.Detach(recovery.Application)
	a.armStale = true // the ledger the timer is armed from changed
	if err != nil {
		return err
	}
	if detached != pn || pn != a.space.nextPN {
		return errSkipMismatch
	}
	a.space.nextPN++
	return nil
}

// outboundPreviousProbe identifies a previous-path probe's datagram, so a
// failed write of it ends the probe rather than the connection.
type outboundPreviousProbe struct {
	app   *pathApplication
	probe *migrationCandidate
}

// outboundPrevious describes the datagram just built for path id to tuple if
// it is the previous-path probe: the path's latest packet number, detached
// for it.
func (c *Conn) outboundPrevious(id uint64, tuple pathTuple) *outboundPreviousProbe {
	if c.multipath == nil {
		return nil
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil {
		return nil
	}
	app := state.application
	m := app.migration
	if m == nil || m.previous == nil || len(m.previous.validation.probes) == 0 || m.previous.tuple != tuple || m.previousPN != app.space.nextPN-1 {
		return nil
	}
	return &outboundPreviousProbe{app: app, probe: m.previous}
}
