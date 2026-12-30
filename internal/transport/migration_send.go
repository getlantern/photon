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
		if !ready && !(local && candidate.offerIDs) {
			return nil, pathTuple{}, nil
		}
		if !local && delay > 0 {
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
	var frames []wire.Frame
	if frame != nil {
		frames = append(frames, frame)
	}
	if local && challengePacket {
		frames = append(frames, state.local.unusedByPeer(id, ping)...)
	}
	// A nominated address is where the peer is now, and may be the only one
	// it still reads. The path's packets go to the last validated address
	// meanwhile. If the RETIREs went only there, a peer that moves on before
	// each address is validated would never learn of them, nor replace the
	// IDs, and this end would run out of IDs to answer it with.
	if !local && size == minimumQUICMTU && app.migration != nil && candidate == app.migration.candidate && (!candidate.requiresNomination || app.migration.candidateNominated) {
		frames = append(frames, c.unacknowledgedRetires(id)...)
	}
	if ping {
		frames = append(frames, wire.PingFrame{})
	}
	out, err := c.sealProbeDatagram(id, peer.cid, frames, size, pn, now)
	if err != nil || out == nil {
		return nil, pathTuple{}, err
	}
	if local && challengePacket {
		candidate.offerIDs = false
		for _, f := range frames {
			switch f := f.(type) {
			case wire.NewConnectionIDFrame:
				state.local.markSent(f.Sequence)
			case wire.PathNewConnectionIDFrame:
				state.local.markSent(f.Sequence)
			}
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
	if !challengePacket || !local {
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
