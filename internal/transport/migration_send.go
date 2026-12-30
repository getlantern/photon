package transport

import (
	"encoding/binary"
	"errors"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// nextMigrationProbe shares the path's nonce/packet-number/key-usage domain,
// but sends to and charges the candidate tuple. Like the previous-path probe
// (migration_previous.go), probes and answers are kept off the path's books:
// their loss and round trip say nothing about the path (RFC 9000 §9.4), and
// the path's window must not hold them back. If the path's network has died,
// that window is full of packets nobody will acknowledge, and the probe is the
// way out. That goes for a peer's new address the path already sends to
// provisionally, too: a new port keeps the old one's window, and left
// unproven, sending goes back to the dead address. The candidate's own budget
// and timers limit its probes, and probePace what the peer's probes and moves
// make the path send.
func (c *Conn) nextMigrationProbe(id uint64, now time.Time) ([]byte, pathTuple, error) {
	state := c.multipath.path(id)
	app := state.application
	var candidate *migrationCandidate
	if app.migration != nil {
		app.migration.expire(now)
		c.settlePeerAddress(id, app, now)
		candidate = app.migration.candidate
	}
	if err := c.retireMigrationReservations(id, candidate); err != nil && !errors.Is(err, ErrSendBuffer) {
		return nil, pathTuple{}, err
	}
	if candidate != nil {
		raw, tuple, err := c.sealMigrationProbe(id, candidate, now, false)
		if err != nil || raw != nil {
			return raw, tuple, err
		}
	}
	if app.migration == nil {
		return nil, pathTuple{}, nil
	}
	// Sealing can evict a responder from the list; walk a copy.
	var responders [maxProbeResponders]*migrationCandidate
	for _, r := range responders[:copy(responders[:], app.migration.responders)] {
		if r.responsePending == nil {
			continue
		}
		raw, tuple, err := c.sealMigrationProbe(id, r, now, false)
		if err != nil || raw != nil {
			return raw, tuple, err
		}
	}
	return c.sealPreviousProbe(id, now)
}

// Immediate migration probes include PING to nominate the new source address;
// explicit-switch and preferred-address probes contain only probing frames.
// validation alone does not authorize ordinary traffic to switch bindings.
// Staged candidates take turns in creation order: each sends only when its own
// validation or pacing timer is due, so an earlier one cannot starve the rest.
func (c *Conn) nextLocalMigrationProbe(id uint64, now time.Time) ([]byte, pathTuple, error) {
	app := c.multipath.path(id).application
	for i := 0; i < len(app.localMigrations); {
		candidate := app.localMigrations[i]
		owned := !c.multipath.path(id).peer.migrationRevoked(candidate)
		if candidate.expire(now) || !owned {
			if !owned {
				candidate.validation.state = PathValidationFailed
				candidate.failure = errMigrationState
				candidate.responsePending = nil
				candidate.responseTail = pathResponseQueue{}
			}
			err := c.cancelLocalMigration(id, candidate)
			if errors.Is(err, ErrSendBuffer) {
				// Retained for a later retry; move past it.
				i++
				continue
			}
			if err != nil {
				return nil, pathTuple{}, err
			}
			continue // removed: index i now holds the next candidate
		}
		raw, tuple, err := c.sealMigrationProbe(id, candidate, now, true)
		if err != nil || raw != nil {
			return raw, tuple, err
		}
		i++
	}
	return nil, pathTuple{}, nil
}

func (c *Conn) sealMigrationProbe(id uint64, candidate *migrationCandidate, now time.Time, local bool) ([]byte, pathTuple, error) {
	if c.pendingWrite != nil {
		return nil, pathTuple{}, nil
	}
	state := c.multipath.path(id)
	app := state.application
	candidate.pacingAt = time.Time{}
	var frame wire.Frame
	delay := app.peerProbes.delay(now, app.sent.RTT.Smoothed)
	// Prepared even if an answer goes first: whatever holds the answer, a due
	// retry then waits for the next send, not on a timer already past.
	var challenge wire.PathChallengeFrame
	var ready bool
	if !candidate.respondOnly {
		var err error
		if challenge, ready, err = candidate.challenge(now); err != nil {
			return nil, pathTuple{}, err
		}
	}
	// An answer that must wait doesn't hold the candidate's own challenge.
	challengePacket := candidate.responsePending == nil || delay > 0
	if challengePacket {
		if candidate.responsePending != nil {
			candidate.pacingAt = now.Add(delay)
		}
		if !ready && !(local && candidate.offerIDs && !c.forwardingBlocked) {
			return nil, pathTuple{}, nil
		}
		// An offer of IDs alone answers the peer's RETIRE, so it is paced
		// like its probes.
		if (!local || !ready) && delay > 0 {
			candidate.pacingAt = now.Add(delay)
			return nil, pathTuple{}, nil
		}
		if ready {
			frame = challenge
		}
	} else {
		frame = *candidate.responsePending
	}
	peerSequence := state.peer.current
	if !candidate.freshCID {
		if !candidate.hasReuseSequence {
			candidate.reuseSequence, candidate.hasReuseSequence = peerSequence, true
		} else if candidate.respondOnly && candidate.reuseSequence != peerSequence {
			// The established CID changed since the peer reused a DCID on
			// this tuple, and the new one went to another address (RFC 9000,
			// section 9.5): answer on a CID of the tuple's own.
			candidate.freshCID = true
		}
	}
	if candidate.freshCID {
		if candidate.hasPeerSequence {
			if _, ok := state.peer.migrationID(candidate, candidate.peerSequence); !ok {
				if !candidate.respondOnly {
					if app.migration != nil && app.migration.candidate == candidate {
						app.migration.candidate = nil
					}
					// Local ownership is checked by nextLocalMigrationProbe before this call.
					return nil, pathTuple{}, nil
				}
				// A responder only answers, so a replacement CID, never sent
				// to another address, can carry what it owes.
				candidate.hasPeerSequence = false
			}
		}
		if !candidate.hasPeerSequence {
			var ok bool
			candidate.peerSequence, ok = state.peer.reserveMigrationID(candidate)
			if !ok && app.migration != nil && app.migration.evictIdleResponder(candidate, state.peer, now, c.migrationPTO(app), &candidate.pacingAt) {
				// On queue pressure, a later pass's sweep retries.
				if err := c.retireMigrationReservations(id, app.migration.candidate); err != nil && !errors.Is(err, ErrSendBuffer) {
					return nil, pathTuple{}, err
				}
				// A reservation never sent is released without a RETIRE, so
				// its ID is free at once.
				candidate.peerSequence, ok = state.peer.reserveMigrationID(candidate)
			}
			if !ok && app.migration != nil && app.migration.yieldPrevious(state.peer) {
				// The probe's CID goes to the sweep, and the peer replaces
				// it once the RETIRE arrives: later passes reserve that.
				if err := c.retireMigrationReservations(id, app.migration.candidate); err != nil && !errors.Is(err, ErrSendBuffer) {
					return nil, pathTuple{}, err
				}
			}
			if !ok {
				return nil, pathTuple{}, nil
			}
			candidate.hasPeerSequence = true
		}
		peerSequence = candidate.peerSequence
	}
	peer := state.peer.active[peerSequence]
	if len(peer.cid) == 0 {
		return nil, pathTuple{}, nil
	}
	size := 1 + len(peer.cid) + 4 + 16 + 9
	ping := local && !candidate.preferred && !candidate.explicitSwitch && challengePacket
	if ping {
		size++
	}
	// While the path sends to the candidate's address provisionally, the
	// path's budget is that address's, and its probes draw on it too: the
	// candidate works on the path's budget and hands it back once sent.
	shared := app.migration != nil && app.migration.provisional == candidate
	if shared {
		candidate.budget = *app.budget
	}
	if candidate.budget.CanSend(1200) {
		size = 1200
	}
	if !candidate.budget.CanSend(size) {
		return nil, pathTuple{}, nil
	}
	if c.packetRoutes != nil && !c.packetRoutes.reserve(candidate.tuple) {
		return nil, pathTuple{}, nil
	}
	pn := app.space.nextPN
	if pn >= wire.MaxVarint {
		return nil, pathTuple{}, c.exhaustPacketNumbers()
	}
	room := size - 1 - len(peer.cid) - 4 - 16
	var frames []wire.Frame
	var invalid error
	add := func(f wire.Frame) bool {
		b, err := f.Append(nil)
		if err != nil {
			invalid = err
		}
		if err != nil || len(b) > room {
			return false
		}
		room -= len(b)
		frames = append(frames, f)
		return true
	}
	if frame != nil {
		add(frame)
	}
	if ping {
		add(wire.PingFrame{})
	}
	// A move spends a connection ID at each end, and each end replaces one
	// once the other retires it. That can't wait for the path's ordinary
	// packets: a Migrate holds the client's until its probe is answered, and
	// the server's may go to an address the client has left, the last one
	// validated. So the packets that make the move repeat both, or the ends
	// run out of IDs, the server can answer nowhere, and the connection is
	// lost.
	nominated := !local && app.migration != nil && candidate == app.migration.candidate && (!candidate.requiresNomination || app.migration.candidateNominated)
	// Neither end may send a non-probing frame where the client only probes
	// (RFC 9000 §9.1), nor the server from its preferred address before it
	// has validated the client there (§9.6.2).
	nonProbing := ping || nominated && !candidate.preferred
	var retires []*sendItem
	repeats := (local && challengePacket || nominated) && size == minimumQUICMTU
	if ping && ready && len(candidate.validation.probes) > 0 {
		if err := c.renewLocalIDs(id); err != nil {
			return nil, pathTuple{}, err
		}
	}
	withheld := false
	if repeats {
		for _, f := range state.local.unusedByPeer(id, nonProbing) {
			if c.blocksCIDAdvertisement(f) && !state.local.sent[newIDSequence(f)] {
				withheld = true // no other socket routes it yet
				continue
			}
			add(f)
		}
	}
	if ping {
		// The ACK owed waits with the rest of the held output, and the
		// server may need it to retire more. It stays owed.
		if _, any := app.space.received.Largest(); any && (app.space.ackPending || app.space.unackedEliciting > 0) {
			ack, err := app.ack(id, now, uint8(c.config.Parameters.AckDelayExponent))
			if err != nil {
				return nil, pathTuple{}, c.fail(err)
			}
			add(c.pathWireFrame(ack))
		}
	}
	// Last: with a large connection ID limit they alone could fill the packet.
	if repeats && nonProbing {
		for _, item := range c.unacknowledgedRetires(id) {
			if !add(item.frame) {
				break // the rest go once these are acknowledged
			}
			retires = append(retires, item)
		}
	}
	if invalid != nil {
		return nil, pathTuple{}, c.fail(invalid)
	}
	out, err := c.sealProbeDatagram(id, peer.cid, frames, size, pn, now)
	if err != nil || out == nil {
		return nil, pathTuple{}, err
	}
	app.noteRetireRepeat(pn, retires)
	if repeats {
		candidate.offerIDs = withheld
	}
	for _, f := range frames {
		switch f.(type) {
		case wire.NewConnectionIDFrame, wire.PathNewConnectionIDFrame:
			state.local.markSent(newIDSequence(f))
		case wire.AckFrame, wire.PathAckFrame:
			c.noteKeyPhaseACK(f)
		}
	}
	if frame == nil {
		if err := candidate.budget.Sent(len(out)); err != nil {
			return nil, pathTuple{}, c.fail(err)
		}
	} else if challenge, ok := frame.(wire.PathChallengeFrame); ok {
		if err := candidate.sent(challenge, len(out), now); err != nil {
			return nil, pathTuple{}, c.fail(err)
		}
	} else {
		if err := candidate.budget.Sent(len(out)); err != nil {
			return nil, pathTuple{}, c.fail(err)
		}
		candidate.popResponse()
		candidate.respondedAt, candidate.respondedPN, candidate.responseLanded = now, pn, false
	}
	if shared {
		*app.budget = candidate.budget
	}
	if err := app.detachPacketNumber(pn); err != nil {
		return nil, pathTuple{}, c.fail(err)
	}
	if !challengePacket || !local || !ready {
		app.peerProbes.sent(now, app.sent.RTT.Smoothed)
	}
	peer.used = true
	state.peer.setActive(peerSequence, peer)
	c.probedIdleActivity(now)
	c.armPathRecovery(id, now)
	c.sentTotals.emitted(len(out))
	c.publishStatistics()
	return out, candidate.tuple, nil
}

// renewLocalIDs replaces the IDs the server has for path id, when a Migrate's
// probe has gone unanswered. The server may be out of IDs to answer with: one
// that spent them on addresses this client has since left can't say so, and
// its RETIREs went there too. They are queued as well, for the old address
// should this move fail.
func (c *Conn) renewLocalIDs(id uint64) error {
	if c.availableSendBytes() < 64*int(issueTarget(c.multipath.peerLimit)) {
		return nil
	}
	frames, err := c.multipath.renew(id)
	if err != nil {
		return c.fail(err)
	}
	for _, f := range frames {
		if err := c.queuePathControl(id, f); err != nil {
			return c.fail(err)
		}
	}
	// Another socket learns to route them only after this packet is built
	// (refreshForwardPublication), so they wait until then.
	if len(frames) > 0 && c.forwardsCIDs {
		c.forwardingBlocked = true
	}
	return nil
}

// newIDSequence returns the sequence number of the connection ID f issues.
func newIDSequence(f wire.Frame) uint64 {
	if f, ok := f.(wire.PathNewConnectionIDFrame); ok {
		return f.Sequence
	}
	return f.(wire.NewConnectionIDFrame).Sequence
}

// sealProbeDatagram seals frames, padded to size, as path id's packet pn to
// cid. Nil means no keys yet; an error has already failed the connection.
func (c *Conn) sealProbeDatagram(id uint64, cid []byte, frames []wire.Frame, size int, pn uint64, now time.Time) ([]byte, error) {
	if err := c.prepareApplicationKeys(); err != nil {
		return nil, c.fail(err)
	}
	keys := c.writeKeys(applicationSpace)
	if keys == nil {
		return nil, nil
	}
	limit, _ := keys.UsageLimits()
	if c.sealed[applicationSpace] >= limit {
		if err := c.InitiateKeyUpdateAt(now); err != nil {
			return nil, c.fail(aeadLimitError())
		}
		keys = c.writeKeys(applicationSpace)
	}
	first := c.greaseQUICBit(0x43)
	if c.applicationKeys.phase {
		first |= 4
	}
	header := append([]byte{first}, cid...)
	header = binary.BigEndian.AppendUint32(header, uint32(pn))
	payload := c.payloadBuffer()
	for _, frame := range frames {
		var err error
		if payload, err = frame.Append(payload); err != nil {
			return nil, c.fail(err)
		}
	}
	payload = append(payload, make([]byte, size-len(header)-16-len(payload))...)
	out, err := keys.SealPathInto(c.sealStorage, header, payload, pn, uint32(id))
	if err != nil {
		return nil, c.fail(err)
	}
	c.sealed[applicationSpace]++
	return out, nil
}
