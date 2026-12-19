package transport

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"sort"

	"github.com/getlantern/photon/internal/wire"
)

type peerID struct {
	cid      []byte
	token    [16]byte
	hasToken bool
	used     bool
	// Reserved CIDs must never be selected for the established tuple.
	reservation *migrationCandidate
}

// peerIDs retains only active IDs. IDs below retireBefore can never become active
// again; a retired ID's NEW_CONNECTION_ID elicits RETIRE_CONNECTION_ID once
// (RFC 9000 Section 19.15), as answered records.
type peerIDs struct {
	active                       map[uint64]peerID
	retired                      map[uint64]struct{}
	current, retireBefore, limit uint64
	// answered holds the latest maxAnswered sequence numbers retired, oldest
	// first: a repeat or stale NEW_CONNECTION_ID for one retires nothing
	// again, whether its RETIRE is waiting, sent or lost and requeued. One
	// older than these elicits another, which is harmless.
	answered []uint64
	// generation changes whenever active does (setActive, deleteActive,
	// clearActive, receiveNew), so the reset-token index can tell an
	// unchanged set without scanning it. A copy carries it along.
	generation uint64
	// reserved is set once any ID is reserved for a migration, and never
	// cleared: until then there is no reservation to retire.
	reserved bool
	// kept holds the sequences below retireBefore that stay active because a
	// migration reserved them when a rotation passed them (rotate). They are
	// active, so active_connection_id_limit bounds them. Copy-on-write, like
	// retired: callers stage shallow copies.
	kept map[uint64]struct{}
	// The current ID, as currentID last looked it up, for this generation
	// and current: every packet sent asks for it.
	cachedID                    peerID
	cachedGeneration, cachedSeq uint64
	cached                      bool
}

// currentID is active[current], cached while neither changes.
func (p *peerIDs) currentID() peerID {
	if p.cacheValid() {
		return p.cachedID
	}
	id := p.active[p.current]
	p.cachedID, p.cachedGeneration, p.cachedSeq, p.cached = id, p.generation, p.current, true
	return id
}

// currentHasCID reports whether currentID has a CID, without copying it.
func (p *peerIDs) currentHasCID() bool {
	if p.cacheValid() {
		return len(p.cachedID.cid) != 0
	}
	return len(p.currentID().cid) != 0
}

// cacheValid reports whether cachedID is active[current].
func (p *peerIDs) cacheValid() bool {
	return p.cached && p.cachedGeneration == p.generation && p.cachedSeq == p.current
}

const maxAnswered = 256

func (p *peerIDs) setActive(seq uint64, id peerID) {
	p.active[seq] = id
	p.generation++
}

func (p *peerIDs) deleteActive(seq uint64) {
	delete(p.active, seq)
	p.unkeep(seq)
	p.generation++
}

func (p *peerIDs) clearActive() {
	clear(p.active)
	p.kept = nil
	p.generation++
}

// unkeep drops seq from kept, copying the set first.
func (p *peerIDs) unkeep(seq uint64) {
	if _, ok := p.kept[seq]; ok {
		kept := maps.Clone(p.kept)
		delete(kept, seq)
		p.kept = kept
	}
}

// isKept reports whether seq is a reserved ID kept below the floor.
func (p *peerIDs) isKept(seq uint64) bool {
	_, ok := p.kept[seq]
	return ok
}

func newPeerIDs(cid []byte, limit uint64) *peerIDs {
	return &peerIDs{active: map[uint64]peerID{0: {cid: clone(cid)}}, limit: limit}
}

// newPathPeerIDs starts an additional path without inventing a handshake CID.
func newPathPeerIDs(limit uint64) *peerIDs {
	return &peerIDs{active: make(map[uint64]peerID), limit: limit}
}

func (p *peerIDs) add(f wire.NewConnectionIDFrame) ([]uint64, error) {
	return p.addWithType(f, 0x18)
}

// addPath assumes the caller has checked path limits, selected the matching
// path state, and checked CID uniqueness across paths.
func (p *peerIDs) addPath(f wire.PathNewConnectionIDFrame) ([]uint64, error) {
	return p.addWithType(f.NewConnectionIDFrame, f.Type())
}

func (p *peerIDs) addWithType(f wire.NewConnectionIDFrame, frameType uint64) ([]uint64, error) {
	violation := func(reason string) ([]uint64, error) {
		return nil, &TransportError{Code: 0xa, FrameType: frameType, Reason: reason}
	}
	if current, ok := p.active[p.current]; ok && len(current.cid) == 0 {
		return violation("NEW_CONNECTION_ID with zero-length destination CID")
	}
	if len(f.ConnectionID) < 1 || len(f.ConnectionID) > 20 || f.Sequence > wire.MaxVarint || f.RetirePriorTo > f.Sequence {
		return nil, &TransportError{Code: 7, FrameType: frameType, Reason: "invalid NEW_CONNECTION_ID"}
	}
	for seq, id := range p.active {
		if seq == f.Sequence {
			if !bytes.Equal(id.cid, f.ConnectionID) || (id.hasToken && id.token != f.StatelessResetToken) {
				return violation("connection ID sequence reused with different data")
			}
		} else if bytes.Equal(id.cid, f.ConnectionID) {
			return violation("connection ID reused with different sequence")
		}
	}
	floor := max(p.retireBefore, f.RetirePriorTo)
	// A kept reservation survives our own floor, not the peer's
	// retire_prior_to, which revokes it.
	keep := func(seq uint64) bool { return p.isKept(seq) && seq >= f.RetirePriorTo }
	next := make(map[uint64]peerID, len(p.active)+1)
	var retire []uint64
	for seq, id := range p.active {
		if seq < floor && !keep(seq) {
			retire = append(retire, seq)
		} else {
			next[seq] = id
		}
	}
	_, selectivelyRetired := p.retired[f.Sequence]
	if (f.Sequence < floor && !keep(f.Sequence)) || selectivelyRetired {
		if !slices.Contains(p.answered, f.Sequence) {
			retire = append(retire, f.Sequence)
		}
	} else {
		next[f.Sequence] = peerID{cid: clone(f.ConnectionID), token: f.StatelessResetToken, hasToken: true, used: next[f.Sequence].used, reservation: next[f.Sequence].reservation}
	}
	if uint64(len(next)) > p.limit {
		return nil, &TransportError{Code: 9, FrameType: frameType, Reason: "active connection ID limit exceeded"}
	}
	current := p.current
	if id, ok := next[current]; !ok || id.reservation != nil {
		current = wire.MaxVarint + 1
		for seq, id := range next {
			if id.reservation == nil {
				current = min(current, seq)
			}
		}
		if current > wire.MaxVarint {
			// Every remaining ID is reserved. One never sent can serve the
			// established tuple without linking it to another address; its
			// holder loses it, as on a revocation. If every one was sent,
			// none is left for the established tuple.
			for seq, id := range next {
				if !id.used {
					current = min(current, seq)
				}
			}
			if id, ok := next[current]; ok {
				id.reservation = nil
				next[current] = id
			}
		}
	}
	retained := maps.Clone(p.retired)
	for seq := range retained {
		if seq < floor {
			delete(retained, seq)
		}
	}
	p.retired = retained
	var kept map[uint64]struct{}
	for seq := range p.kept {
		if _, ok := next[seq]; ok {
			if kept == nil {
				kept = make(map[uint64]struct{})
			}
			kept[seq] = struct{}{}
		}
	}
	p.kept = kept
	p.active, p.current, p.retireBefore = next, current, floor
	p.generation++
	sort.Slice(retire, func(i, j int) bool { return retire[i] < retire[j] })
	p.answer(retire)
	return retire, nil
}

// answer records sequences retired, keeping the latest maxAnswered.
func (p *peerIDs) answer(sequences []uint64) {
	if len(sequences) == 0 {
		return
	}
	answered := append(slices.Clone(p.answered), sequences...)
	if extra := len(answered) - maxAnswered; extra > 0 {
		answered = answered[extra:]
	}
	p.answered = answered
}

// nextUnused selects deterministically without changing CID ownership.
func (p *peerIDs) nextUnused() (uint64, bool) {
	var next uint64
	found := false
	for seq, id := range p.active {
		if seq > p.current && !id.used && id.reservation == nil && (!found || seq < next) {
			next, found = seq, true
		}
	}
	return next, found
}

// rotate switches to the next higher unused sequence and retires the earlier
// IDs no migration has reserved: an AddPath handle's or Conn.Migrate's staged
// candidate keeps its CID through a rotation. The floor rises to the new
// current sequence, so retransmissions can't reactivate a retired ID; a
// reserved one below it is kept (kept) until its migration ends, and every
// rotation prunes the tombstones below the floor. The caller stages p and
// commits the RETIRE_CONNECTION_ID frames with it.
func (p *peerIDs) rotate() ([]uint64, error) {
	next, found := p.nextUnused()
	if !found {
		return nil, errors.New("quic: no unused peer connection ID")
	}
	var retired []uint64
	kept := maps.Clone(p.kept)
	for seq, id := range p.active {
		if seq >= next {
			continue
		}
		if id.reservation == nil {
			retired = append(retired, seq)
		} else {
			if kept == nil {
				kept = make(map[uint64]struct{})
			}
			kept[seq] = struct{}{}
		}
	}
	for _, seq := range retired {
		delete(p.active, seq)
		delete(kept, seq)
	}
	p.generation++
	p.kept = kept
	floor := max(p.retireBefore, next)
	tombstones := maps.Clone(p.retired)
	for seq := range tombstones {
		if seq < floor {
			delete(tombstones, seq)
		}
	}
	p.retired = tombstones
	p.current = next
	p.retireBefore = floor
	sort.Slice(retired, func(i, j int) bool { return retired[i] < retired[j] })
	p.answer(retired)
	return retired, nil
}

// retireReserved removes only a spent reservation. The sparse tombstone prevents
// delayed NEW_CONNECTION_ID frames from reviving it while lower IDs remain live.
// The caller must commit its reliable retirement frame in the same transaction.
func (p *peerIDs) retireReserved(candidate *migrationCandidate, seq uint64) error {
	id, ok := p.migrationID(candidate, seq)
	kept := p.isKept(seq)
	if !ok || (!id.used && !kept) || seq == p.current {
		return errMigrationState
	}
	// Below the floor, which already refuses it, it needs no tombstone.
	if seq >= p.retireBefore {
		if len(p.retired) >= maxPeerCIDHistory {
			return errPathCIDCapacity
		}
		retired := maps.Clone(p.retired)
		if retired == nil {
			retired = make(map[uint64]struct{})
		}
		retired[seq] = struct{}{}
		p.retired = retired
	}
	p.deleteActive(seq)
	p.answer([]uint64{seq})
	return nil
}
