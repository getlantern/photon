package transport

import (
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// receiveLocalMigrationCandidate accepts validation and CID control on the
// nominated tuple, and response proof on other local tuples with the same peer.
// It does not dispatch application frames before the socket owner commits
// migration, nor record or acknowledge a packet, but for one that repeats
// RETIREs and leaves nothing to dispatch. A bounded response FIFO limits
// authenticated challenge floods; output uses the candidate's CID and credit,
// and answers a pace of their own (probePace).
func (c *Conn) receiveLocalMigrationCandidate(raw []byte, tuple pathTuple, now time.Time, marking ECN) error {
	if c.config.Server {
		return nil
	}
	// Authentication records idle activity, packet numbers, and key-phase
	// observations. Replayed ciphertext from an address this candidate does not
	// authorize must be dropped before any of that state changes.
	h, err := c.parseHeader(raw)
	if err != nil {
		return nil
	}
	id, ok := c.multipath.lookupLocal(h.DCID)
	if !ok {
		return nil
	}
	if selected := c.multipath.path(id).application; selected == nil || !selected.migratingTo(tuple.remote) {
		return nil
	}
	authenticated, err := c.authenticateMultipathPacketECN(raw, now, marking)
	if err != nil || authenticated == nil {
		return err
	}
	state := c.multipath.path(authenticated.packet.pathID)
	app := state.application
	if c.multipath.abandonment(authenticated.packet.pathID) != nil {
		return nil
	}
	owned := func(candidate *migrationCandidate) bool {
		_, ok := state.peer.migrationID(candidate, candidate.peerSequence)
		return ok && candidate.tuple.remote == tuple.remote && !candidate.expire(now)
	}
	// A response validates the tuple its challenge went out on, wherever it
	// arrives (RFC 9000 section 8.2.2), so every candidate may claim it.
	proof := func(skip *migrationCandidate) {
		for _, frame := range authenticated.packet.frames {
			if response, ok := frame.(wire.PathResponseFrame); ok {
				for _, other := range app.localMigrations {
					if other != skip && owned(other) {
						other.responseProof(response, now)
					}
				}
			}
		}
	}
	candidate := app.localMigrationOn(tuple.local)
	if candidate == nil || candidate.tuple != tuple || !owned(candidate) {
		proof(nil)
		return nil
	}
	proof(candidate)
	applied, err := c.receiveMigrationCIDControl(&authenticated.packet, now)
	if err != nil {
		return err
	}
	if _, ok := state.peer.migrationID(candidate, candidate.peerSequence); !ok {
		return nil
	}
	freshChallenges, err := app.recordCandidateChallenges(authenticated.packet.number, authenticated.packet.frames, now)
	if err != nil {
		return err
	}
	for _, frame := range authenticated.packet.frames {
		switch f := frame.(type) {
		case wire.PathResponseFrame:
			candidate.response(tuple, f, now)
		case wire.PathChallengeFrame:
			if !freshChallenges {
				continue
			}
			if err := candidate.queueResponse(wire.PathResponseFrame{Data: f.Data}); err != nil {
				return err
			}
		}
	}
	// Acknowledge a packet that repeated RETIREs, so the server can count
	// them delivered, unless it also carries a frame left out here.
	retired := false
	for _, frame := range authenticated.packet.frames {
		switch frame.(type) {
		case wire.RetireConnectionIDFrame, wire.PathRetireConnectionIDFrame:
			retired = true
		case wire.PaddingFrame, wire.PingFrame, wire.PathChallengeFrame, wire.PathResponseFrame, wire.NewConnectionIDFrame, wire.PathNewConnectionIDFrame:
		default:
			return nil
		}
	}
	if !retired || !applied {
		return nil
	}
	_, err = c.recordMultipathPacket(authenticated, now)
	return err
}
