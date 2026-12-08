package transport

import (
	"github.com/getlantern/photon/internal/wire"
	"time"
)

// receiveMigrationResponse runs only after authentication. A token validates
// the tuple on which its challenge was sent, not the response's arrival tuple.
func (c *Conn) receiveMigrationResponse(id uint64, frame wire.PathResponseFrame, now time.Time) error {
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return nil
	}
	app := state.application
	app.migration.previousResponse(frame, now)
	for _, candidate := range app.localMigrations {
		if _, owned := state.peer.migrationID(candidate, candidate.peerSequence); owned {
			candidate.responseProof(frame, now)
		}
	}
	if app.migration != nil && app.migration.candidate != nil {
		candidate := app.migration.candidate
		proved := candidate.responseProof(frame, now)
		app.migration.liftProvisional(app)
		if proved {
			_, err := c.commitPeerRebinding(id, candidate, now)
			return err
		}
	}
	return nil
}
