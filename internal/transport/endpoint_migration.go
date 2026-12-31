package transport

import (
	"errors"
	"net/netip"
	"time"
)

// movedPath is a path that has moved by itself, and from where.
type movedPath struct {
	conn *Conn
	path uint64
	from netip.AddrPort
}

// serviceLocalMigrations runs before output on the serialized socket owner.
// A dead candidate socket cancels the attempt; a validated live socket can
// become the established binding. Queue pressure leaves retryable ownership.
func (e *ServerEndpoint) serviceLocalMigrations(c *Conn, now time.Time) error {
	if c.config.Server || c.multipath == nil || c.Closing() || c.Draining() {
		return nil
	}
	if state, ok := c.multipath.only(); ok && (state.application == nil || len(state.application.localMigrations) == 0) {
		return nil
	}
	for id, state := range c.multipath.all() {
		if state.application == nil || c.multipath.abandonment(id) != nil {
			continue
		}
		// Cancellation edits the list, so walk a copy. It lives on the stack:
		// this runs before every output pass while any candidate is pending.
		// Commits here only take the automatic or preferred candidate;
		// staged ones wait for Switch.
		var snapshot [maxLocalMigrations]*migrationCandidate
		n := copy(snapshot[:], state.application.localMigrations)
		for _, candidate := range snapshot[:n] {
			var err error
			if !e.localSocketAvailable(c, candidate.tuple.local) {
				candidate.validation.state = PathValidationFailed
				candidate.responsePending = nil
				err = c.cancelLocalMigration(id, candidate)
			} else if candidate.validation.state == PathValidationFailed {
				err = c.cancelLocalMigration(id, candidate)
			} else if candidate.validation.state == PathValidated {
				// A peer retirement can revoke the reservation between proof and commit.
				if _, owned := state.peer.migrationID(candidate, candidate.peerSequence); !owned {
					candidate.validation.state = PathValidationFailed
					candidate.failure = errMigrationState
					candidate.responsePending = nil
					candidate.responseTail = pathResponseQueue{}
					err = c.cancelLocalMigration(id, candidate)
				} else if !candidate.explicitSwitch {
					from := state.application.network.local
					if err = c.commitLocalMigration(id, candidate, now); err == nil {
						e.movedFrom = append(e.movedFrom, movedPath{c, id, from})
					}
				}
			}
			if err != nil && !errors.Is(err, ErrSendBuffer) && !errors.Is(err, errOperationWouldBlock) {
				return err
			}
		}
	}
	return nil
}
