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
// just left. That tuple was validated, so the probe isn't held to the
// amplification limit. It uses a fresh peer CID when the migration did, so
// the new CID isn't linked to the old address.
func (c *Conn) probePreviousPath(app *pathApplication, old pathTuple, freshCID bool, now time.Time) error {
	probe, err := newUncreditedMigrationCandidate(old, now, c.migrationPTO(app))
	if err != nil {
		return err
	}
	probe.budget.Validate()
	probe.freshCID, probe.previous = freshCID, true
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
