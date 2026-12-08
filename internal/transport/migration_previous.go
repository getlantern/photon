package transport

import (
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// RFC 9000 §9.3.3: in response to an apparent migration, an endpoint MUST
// validate the previously active path with PATH_CHALLENGE. An off-path
// attacker forwarding copies of genuine packets can otherwise steer the
// connection through itself: the forwarded copies arrive first and the
// genuine ones are dropped as duplicates. The challenge draws fresh packets
// from the peer on its real path, and a newer non-probing packet there moves
// the connection back through ordinary migration (migration_receive.go). The
// probe never commits anything itself: it only challenges, and is done when
// a response arrives on any path or its three PTOs run out.

// probePreviousPath starts the challenge to old, the tuple a peer rebinding
// just left on the CID it already used there. That tuple was validated, so
// the probe isn't held to the amplification limit.
//
// A migration on a CID the peer hadn't used on the established tuple isn't
// probed. The attack this guards against forwards copies of genuine packets,
// which carry the established CID; §9.3.3 notes a change in CID more likely
// means an intentional migration. And such a probe would hold a spare peer
// CID of its own, which a peer issuing few (four, by default) needs for the
// probes of its next migration: holding one left those unanswered.
func (c *Conn) probePreviousPath(app *pathApplication, old pathTuple, sequence uint64, now time.Time) error {
	probe, err := newUncreditedMigrationCandidate(old, now, c.migrationPTO(app))
	if err != nil {
		return err
	}
	probe.budget.Validate()
	probe.previous = true
	// The CID the old tuple used: should the established CID change before
	// the first probe, that probe takes one of its own (migration_send.go).
	probe.reuseSequence, probe.hasReuseSequence = sequence, true
	app.migration.previous, app.migration.previousDue = probe, true
	return nil
}

// previousResponse completes the previous-path probe on a matching response,
// which validates it whatever path it arrives on (RFC 9000 §8.2.3).
func (m *migrationSelection) previousResponse(frame wire.PathResponseFrame, now time.Time) {
	if m != nil && m.previous != nil && m.previous.responseProof(frame, now) {
		m.previous = nil
	}
}

func (c *migrationCandidate) validationOrNil() *pathValidation {
	if c == nil {
		return nil
	}
	return &c.validation
}

// yieldPrevious gives up the previous-path probe, and the peer CID it holds,
// for a candidate or responder that can't reserve one, and reports whether it
// did. A migration under way matters more than this check on the path the
// peer left: holding the CID could leave the peer's probes unanswered when it
// supplies few.
func (m *migrationSelection) yieldPrevious(c *migrationCandidate) bool {
	if m.previous == nil || m.previous == c || !m.previous.hasPeerSequence {
		return false
	}
	m.previous, m.previousDue = nil, false
	return true
}
