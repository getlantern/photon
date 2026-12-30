package transport

import (
	"slices"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// maxProbeResponders bounds the tuples a path answers beside its migration
// slot: as many as a client probes from at once.
const maxProbeResponders = maxLocalMigrations

// A server must answer every PATH_CHALLENGE (RFC 9000, section 8.2.2), but
// its migration slot tracks one tuple. A responder is a candidate that only
// answers: it sends PATH_RESPONSE on its tuple within that tuple's
// anti-amplification credit, on a peer CID of its own when the peer probed
// with a fresh one, and never challenges, nominates or commits the tuple.

// responding reports whether m has a responder with a response to send.
func (m *migrationSelection) responding() bool {
	for _, r := range m.responders {
		if r.responsePending != nil {
			return true
		}
	}
	return false
}

// responder returns tuple's responder, credited with bytes, or with create a
// new one if there's room. Nil means there is none, or the bound is reached
// and the challenge goes unanswered, as before responders existed.
func (m *migrationSelection) responder(tuple pathTuple, create, freshCID bool, bytes int, now time.Time, pto time.Duration) (*migrationCandidate, error) {
	tuple, err := canonicalPathTuple(tuple.local, tuple.remote)
	if err != nil {
		return nil, err
	}
	m.expire(now)
	for _, r := range m.responders {
		if r.tuple == tuple {
			return r, r.credit(tuple, bytes, now)
		}
	}
	if !create || tuple == m.validated || len(m.responders) >= maxProbeResponders {
		return nil, nil
	}
	r, err := newMigrationCandidate(tuple, bytes, now, pto)
	if err != nil {
		return nil, err
	}
	r.respondOnly, r.freshCID = true, freshCID
	m.responders = append(m.responders, r)
	return r, nil
}

// respondsWithCID reports whether tuple has a responder holding a peer CID the
// peer hasn't retired, which a candidate for the tuple would take over (promoteResponder).
func (m *migrationSelection) respondsWithCID(tuple pathTuple, peers *peerIDs) bool {
	return slices.ContainsFunc(m.responders, func(r *migrationCandidate) bool {
		return r.tuple == tuple && r.hasPeerSequence && !peers.migrationRevoked(r)
	})
}

// adoptResponder keeps a candidate displaced from the slot answering on its
// tuple, with the peer CID it holds, when the peer probed that tuple or it
// owes responses. Retiring at once a CID that just carried a response would
// race the response itself: the peer can process the RETIRE, sent on another
// path, first and then drop the response for its unknown CID. A displaced
// nomination that owes nothing, such as a NAT binding the peer left, is
// dropped and its CID retired.
func (m *migrationSelection) adoptResponder(c *migrationCandidate, now time.Time, pto time.Duration) {
	if c == nil || c == m.candidate || c.committed || c.expire(now) || (!c.requiresNomination && c.responsePending == nil) || len(m.responders) >= maxProbeResponders || (m.candidate != nil && m.candidate.tuple == c.tuple) {
		return
	}
	c.respondOnly = true
	c.validation = pathValidation{state: PathValidating, interval: pto, expires: now.Add(3 * pto)}
	c.pending = wire.PathChallengeFrame{}
	c.pacingAt = time.Time{}
	m.responders = append(m.responders, c)
}

// evictIdleResponder gives up the oldest responder that owes nothing but holds
// a peer CID, for a candidate that needs one, and reports whether it did. The
// caller retires its CID at once, for the peer to issue a replacement. Holding
// CIDs past their responses guards those responses against their RETIRE
// overtaking them, but must not starve a probe: a peer may supply few. So a
// responder is given up only once the packet carrying its last response was
// acknowledged, or wait has passed since it was sent: the response crossed a
// tuple with no RTT estimate. A loss verdict doesn't count, since packets on a
// faster tuple share its number space and can reorder past it. Until then,
// retry is set to when the first one may be given up.
func (m *migrationSelection) evictIdleResponder(needs *migrationCandidate, peers *peerIDs, now time.Time, wait time.Duration, retry *time.Time) bool {
	for i, r := range m.responders {
		// One whose CID was revoked holds none, and evicting it frees nothing.
		if r == needs || r.responsePending != nil || !r.hasPeerSequence || peers.migrationRevoked(r) {
			continue
		}
		if landed := r.respondedAt.Add(wait); !r.respondedAt.IsZero() && !r.responseLanded && now.Before(landed) {
			if retry.IsZero() || landed.Before(*retry) {
				*retry = landed
			}
			continue
		}
		r.validation.state = PathValidationFailed
		m.responders = slices.Delete(m.responders, i, i+1)
		return true
	}
	return false
}

// acknowledged marks the candidates whose last PATH_RESPONSE ack covers. It
// reads the frame, so a late ACK counts after recovery gave the packet up.
func (m *migrationSelection) acknowledged(ack wire.AckFrame) {
	mark := func(c *migrationCandidate) {
		if c != nil && !c.respondedAt.IsZero() && !c.responseLanded && ack.Acknowledges(c.respondedPN) {
			c.responseLanded = true
		}
	}
	mark(m.candidate)
	for _, r := range m.responders {
		mark(r)
	}
}

func (m *migrationSelection) expireResponders(now time.Time) {
	m.responders = slices.DeleteFunc(m.responders, func(r *migrationCandidate) bool { return r.expire(now) })
}

func (a *pathApplication) ownsProbeResponder(c *migrationCandidate) bool {
	return c != nil && a.migration != nil && slices.Contains(a.migration.responders, c)
}

// answerProbe handles an authenticated packet on a tuple the migration slot
// didn't take. Fresh challenges get a responder and PATH_RESPONSEs; any packet
// on an existing responder's tuple credits it and has its CID frames
// processed, as the slot candidate's do.
func (c *Conn) answerProbe(app *pathApplication, packet *pathPacket, tuple pathTuple, freshCID bool, bytes int, now time.Time) error {
	fresh, err := app.recordCandidateChallenges(packet.number, packet.frames, now)
	if err != nil {
		return err
	}
	pto := c.migrationPTO(app)
	r, err := app.migration.responder(tuple, fresh, freshCID, bytes, now, pto)
	if err != nil || r == nil {
		return err
	}
	if !r.freshCID && !r.hasReuseSequence {
		r.reuseSequence, r.hasReuseSequence = c.multipath.path(packet.pathID).peer.current, true
	}
	if _, err := c.receiveMigrationCIDControl(packet, now); err != nil {
		return err
	}
	if !fresh {
		return nil
	}
	for _, frame := range packet.frames {
		if f, ok := frame.(wire.PathChallengeFrame); ok {
			if r.queueResponse(wire.PathResponseFrame{Data: f.Data}) != nil {
				break // bounded: the peer retransmits
			}
		}
	}
	// Fresh challenges keep it while the peer probes this tuple.
	r.validation.expires = now.Add(3 * pto)
	return nil
}

// promoteResponder hands a new slot candidate the responses, unspent
// amplification credit and peer CID its tuple's responder holds: the credit
// was earned on that tuple and the CID already went to that address.
func (c *Conn) promoteResponder(id uint64, app *pathApplication, candidate *migrationCandidate) {
	m := app.migration
	i := slices.IndexFunc(m.responders, func(r *migrationCandidate) bool { return r.tuple == candidate.tuple })
	if i < 0 {
		return
	}
	r := m.responders[i]
	m.responders = slices.Delete(m.responders, i, i+1)
	candidate.budget.absorb(r.budget)
	if candidate.responsePending == nil {
		candidate.responsePending, candidate.responseTail = r.responsePending, r.responseTail
	}
	// The last response may still be in flight on the CID handed over below:
	// eviction must keep waiting for it.
	if r.respondedAt.After(candidate.respondedAt) {
		candidate.respondedAt, candidate.respondedPN, candidate.responseLanded = r.respondedAt, r.respondedPN, r.responseLanded
	}
	// Transfer even when the nominating packet reused a DCID the established
	// tuple saw: dropping the reservation would retire the CID at once, racing
	// the responses it carried. The candidate then uses it, as a fresh one.
	if !r.hasPeerSequence || candidate.hasPeerSequence {
		return
	}
	peers := c.multipath.path(id).peer
	if peer, ok := peers.migrationID(r, r.peerSequence); ok {
		peer.reservation = candidate
		peers.setActive(r.peerSequence, peer)
		candidate.peerSequence, candidate.hasPeerSequence = r.peerSequence, true
		candidate.freshCID = true
	}
}
