package transport

import (
	"context"
	"errors"
	"net/netip"
	"time"
)

// Migrate opens a client socket and migrates the primary path. Completion wins
// a cancellation race once the owner has committed the new binding.
func (s *UDPServer) Migrate(ctx context.Context, c *Conn, local netip.AddrPort) error {
	return s.MigratePath(ctx, c, 0, local)
}

// MigratePath migrates an established client path without changing its ID.
func (s *UDPServer) MigratePath(ctx context.Context, c *Conn, id uint64, local netip.AddrPort) error {
	if !local.IsValid() || local.Addr().IsUnspecified() || local.Addr().IsMulticast() {
		return errPathBinding
	}
	if err := s.waitConfirmed(ctx, c); err != nil {
		return err
	}
	var old, preferredRemote netip.AddrPort
	// reserved: this call holds the cross-family reservation; claimed: it
	// also took the automatic preferred-address attempt.
	reserved, claimed := false, false
	if err := s.Do(ctx, func(e *ServerEndpoint) error {
		if _, ok := e.router.entries[c]; !ok || e.networks[c] == nil {
			return errConnectionOwner
		}
		if err := c.check(); err != nil {
			return err
		}
		if c.config.Server || !c.confirmed || c.multipath == nil || c.multipath.abandonment(id) != nil || c.multipath.path(id) == nil {
			return errPathInitiation
		}
		app := c.multipath.path(id).application
		// Staged AddPath candidates can be probing; another Migrate or a
		// preferred-address migration can't be pending.
		if app == nil || app.network == nil || app.pendingMigrate() != nil {
			return errPathInitiation
		}
		remote, cross, err := c.crossFamilyRemote(id, local)
		if err != nil {
			return err
		}
		if cross {
			// One cross-family call at a time: two could both pass these checks
			// before either installs a candidate, and one's release could then
			// free the automatic attempt while the other still needs it held.
			if c.familyMigrating || len(app.localMigrations) != 0 || (app.migration != nil && app.migration.candidate != nil) {
				return errPathInitiation
			}
			// This migration is the preferred-address one: the automatic
			// attempt must neither start on the new socket nor move back.
			// A failed call releases it (release below).
			preferredRemote = remote
			claimed, c.preferredAttempted = !c.preferredAttempted, true
			reserved, c.familyMigrating = true, true
		}
		return nil
	}); err != nil {
		return err
	}
	// finish ends this call's reservation. A failed call also returns the
	// automatic preferred-address attempt it claimed, leaving the connection
	// as it found it.
	finish := func(e *ServerEndpoint, committed bool) {
		if _, ok := e.router.entries[c]; !ok || !reserved {
			return
		}
		c.familyMigrating = false
		if claimed && !committed {
			c.preferredAttempted = false
		}
	}
	socket, address, err := s.openSocket(ctx, local, openedSocket{conn: c, path: id, pending: true})
	if err != nil {
		s.Do(context.Background(), func(e *ServerEndpoint) error { finish(e, false); return nil })
		return err
	}
	var candidate *migrationCandidate
	err = s.Wait(ctx, func(e *ServerEndpoint) (bool, error) {
		if _, ok := e.router.entries[c]; !ok || e.networks[c] == nil {
			return true, errConnectionOwner
		}
		if !e.locals[address] {
			return true, errPathBinding
		}
		var prepareErr error
		if preferredRemote.IsValid() {
			candidate, prepareErr = c.preparePreferredMigration(address, preferredRemote, time.Now())
		} else {
			candidate, prepareErr = c.prepareLocalMigration(id, address, time.Now())
		}
		if prepareErr == nil {
			// Socket opening may overlap a completed migration. Capture the
			// predecessor in the same transaction that reserves this candidate.
			old = c.multipath.path(id).application.network.local
		}
		if errors.Is(prepareErr, errPathCIDCapacity) {
			return false, nil
		}
		return true, prepareErr
	})
	if err == nil {
		err = s.Wait(ctx, func(e *ServerEndpoint) (bool, error) {
			if candidate.committed {
				return true, nil
			}
			if _, ok := e.router.entries[c]; !ok {
				return true, errConnectionOwner
			}
			if err := c.check(); err != nil {
				return true, err
			}
			if c.multipath == nil || c.multipath.abandonment(id) != nil || !c.multipath.path(id).application.ownsLocalMigration(candidate) || candidate.validation.state == PathValidationFailed {
				return true, errMigrationState
			}
			return false, nil
		})
	}
	// Finalize on the owner even when the caller canceled: never close a socket
	// concurrently with a commit or leave a canceled candidate eligible to commit.
	committed := false
	cleanupErr := s.Do(context.Background(), func(e *ServerEndpoint) error {
		committed = candidate != nil && candidate.committed
		finish(e, committed) // in the transaction that removes the socket it would use
		if committed {
			s.migrated(e, old, address, c, id)
			return nil
		}
		if _, ok := e.router.entries[c]; ok && candidate != nil && c.multipath != nil && c.multipath.path(id) != nil {
			app := c.multipath.path(id).application
			if app != nil && app.ownsLocalMigration(candidate) {
				candidate.validation.state = PathValidationFailed
				candidate.responsePending = nil
				// For want of room in a queue it stays, failed, for
				// serviceLocalMigrations. Any other error would last, and is
				// c's alone: others may use the socket.
				usable := c.check() == nil
				if cancelErr := c.cancelLocalMigration(id, candidate); usable && cancelErr != nil && !errors.Is(cancelErr, ErrSendBuffer) {
					c.fail(cancelErr)
					e.Remove(c)
				}
			}
		}
		s.releaseOpened(e, address, false)
		return nil
	})
	if committed {
		return nil
	}
	if cleanupErr != nil {
		socket.Close()
	}
	if err != nil {
		return err
	}
	return cleanupErr
}

// A primary socket may also back other connections or paths. Retire it only
// after checking all current bindings and pending migrations on this owner.
func (s *UDPServer) removeUnusedMigrationSocket(e *ServerEndpoint, socket netip.AddrPort) {
	if needed, late := s.migrationSocketUse(e, socket, time.Now()); !needed && late.IsZero() {
		_ = s.removeSocketOnOwner(e, socket)
	}
}

// migrationSocketUse reports whether a socket has to stay. If not, late is how
// long packets may still be on their way to it for a path that has just left it
// (takesLate), or zero.
func (s *UDPServer) migrationSocketUse(e *ServerEndpoint, socket netip.AddrPort, now time.Time) (needed bool, late time.Time) {
	if !e.locals[socket] || len(e.locals) <= 1 {
		return true, time.Time{}
	}
	for c, owner := range e.networks {
		if c.multipath == nil {
			if e.socketCovers(socket, owner.primary.local) {
				return true, time.Time{}
			}
			continue
		}
		if c.Closing() && c.closing.network != nil && e.socketCovers(socket, c.closing.network.local) {
			return true, time.Time{}
		}
		for id, state := range c.multipath.all() {
			if c.multipath.abandonment(id) != nil || state.application == nil {
				continue
			}
			app := state.application
			if app.network != nil && e.socketCovers(socket, app.network.local) {
				return true, time.Time{}
			}
			for _, candidate := range app.localMigrations {
				// A failed one only waits to retire its connection ID.
				if candidate.validation.state != PathValidationFailed && e.socketCovers(socket, candidate.tuple.local) {
					return true, time.Time{}
				}
			}
			for _, l := range app.left {
				if l.until.After(now) && l.until.After(late) && e.socketCovers(socket, l.tuple.local) {
					late = l.until
				}
			}
		}
	}
	// e.local is where a client without an owner sends: one still waiting
	// for its first reply, or one AddClient adds later through a wildcard.
	// Only a dedicated dial endpoint, which takes no more clients, can
	// retire it.
	if socket == e.local && (len(e.networks) < len(e.conns) || socket.Addr().IsUnspecified() && !e.closeWhenIdle) {
		return true, time.Time{}
	}
	return false, late
}
