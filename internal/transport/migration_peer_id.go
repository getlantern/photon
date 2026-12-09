package transport

// reserveMigrationID gives a candidate exclusive use of an unused peer CID.
// Reservation does not change the established tuple's current CID or mark the
// ID used: blocked output can be canceled without consuming a privacy budget.
// All operations run on the connection owner.
func (p *peerIDs) reserveMigrationID(candidate *migrationCandidate) (uint64, bool) {
	if candidate == nil {
		return 0, false
	}
	// The preferred_address connection ID has sequence 1 (RFC 9000, section
	// 5.1.1), so the lowest free one is it until a candidate takes it. One that
	// leaves it for a preferred migration still to come takes it last.
	rank := func(seq uint64) uint64 {
		if candidate.sparePreferredID && seq == 1 {
			return seq + 1<<62
		}
		return seq
	}
	var selected uint64
	found := false
	for seq, id := range p.active {
		if id.reservation == candidate {
			return seq, true
		}
		if seq != p.current && !id.used && id.reservation == nil && len(id.cid) != 0 && (!found || rank(seq) < rank(selected)) {
			selected, found = seq, true
		}
	}
	if found {
		id := p.active[selected]
		id.reservation = candidate
		p.setActive(selected, id)
		p.reserved = true
	}
	return selected, found
}

// migrationID returns an active reservation. A RETIRE_PRIOR_TO update can
// revoke it; callers must check again before each probe and binding commit.
func (p *peerIDs) migrationID(candidate *migrationCandidate, seq uint64) (peerID, bool) {
	id, ok := p.active[seq]
	return id, ok && candidate != nil && id.reservation == candidate
}

// migrationRevoked reports whether a candidate lost the reservation it held. A
// candidate moved to a new peer address holds none until it next probes.
func (p *peerIDs) migrationRevoked(candidate *migrationCandidate) bool {
	if !candidate.hasPeerSequence {
		return false
	}
	_, ok := p.migrationID(candidate, candidate.peerSequence)
	return !ok
}

// sentMigrationID is called only after packet construction commits. The used
// bit is also needed to recognize stateless reset tokens on the candidate.
func (p *peerIDs) sentMigrationID(candidate *migrationCandidate, seq uint64) bool {
	id, ok := p.migrationID(candidate, seq)
	if !ok {
		return false
	}
	id.used = true
	p.setActive(seq, id)
	return true
}

// cancelMigrationID releases an unsent reservation. A sent ID remains excluded
// from ordinary selection and requires a reliably queued retirement; the caller
// must arrange that retirement before deleting it. The return value distinguishes
// this outstanding retirement from a cancellation requiring no wire output.
func (p *peerIDs) cancelMigrationID(candidate *migrationCandidate, seq uint64) (retire bool) {
	id, ok := p.migrationID(candidate, seq)
	if !ok {
		return false
	}
	// One kept below the floor (rotate) can't serve as a spare again: retire
	// it too, though the peer never saw it used.
	if id.used || p.isKept(seq) {
		return true
	}
	id.reservation = nil
	p.setActive(seq, id)
	if _, ok := p.active[p.current]; !ok {
		p.current = seq
	}
	return false
}

// commitMigrationID may run only in the same owner transaction as the validated
// address switch. Former CIDs remain active for outstanding/reset state; this
// method excludes previously used IDs from selection on the new address.
// Their reliable retirement must be staged separately by the binding owner.
func (p *peerIDs) commitMigrationID(candidate *migrationCandidate, seq uint64) bool {
	id, ok := p.migrationID(candidate, seq)
	if !ok || !id.used || candidate.validation.state != PathValidated {
		return false
	}

	for oldSeq, old := range p.active {
		if oldSeq != seq && old.used && old.reservation == nil {
			old.reservation = candidate
			p.setActive(oldSeq, old)
			p.reserved = true
		}
	}
	id.reservation = nil
	p.setActive(seq, id)
	p.current = seq
	return true
}
