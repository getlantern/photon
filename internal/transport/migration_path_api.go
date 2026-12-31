package transport

import (
	"context"
	"errors"
	"net/netip"
	"sync/atomic"
	"time"
)

var ErrPathClosed = errors.New("quic: path closed")
var ErrPathNotValidated = errors.New("quic: path not yet validated")
var errActiveMigrationPath = errors.New("quic: cannot close the active migration path")

// MigrationPath associates a foreign socket with the primary path. Mutable
// state belongs to owner; addresses are a separately published immutable pair.
// Probe callers serialize through a context-aware gate, without holding an
// owner goroutine or preventing Close from canceling an in-progress probe.
type MigrationPath struct {
	owner     *UDPServer
	conn      *Conn
	route     *handoffRoute
	local     netip.AddrPort
	addresses atomic.Pointer[pathTuple]
	gate      chan struct{}
	candidate *migrationCandidate
	closed    bool
}

// AddMigrationPath associates an already-owned socket, without probing it or
// transferring socket ownership. Cross-owner setup calls occur outside callbacks.
func (s *UDPServer) AddMigrationPath(ctx context.Context, c *Conn, source *UDPServer) (*MigrationPath, error) {
	if source == nil || source == s {
		return nil, errPathBinding
	}
	check := func(e *ServerEndpoint) error {
		if _, ok := e.router.entries[c]; !ok || e.networks[c] == nil {
			return errConnectionOwner
		}
		if err := c.check(); err != nil {
			return err
		}
		if err := e.networks[c].activate(time.Now()); err != nil {
			return err
		}
		if c.config.Server || !c.confirmed || c.multipath == nil || c.multipath.path(0) == nil || c.multipath.path(0).application == nil {
			return errPathInitiation
		}
		if c.peerParams.DisableActiveMigration {
			return errPathInitiation
		}
		return nil
	}
	if err := s.waitConfirmed(ctx, c); err != nil {
		return nil, err
	}
	if err := s.Do(ctx, check); err != nil {
		return nil, err
	}
	h, err := s.handoffTarget(ctx)
	if err != nil {
		return nil, err
	}
	writer, err := source.foreignWriteTarget(ctx)
	if err != nil {
		return nil, err
	}
	route, err := source.registerHandoffRoute(ctx, h, nil)
	if err != nil {
		return nil, err
	}
	p := &MigrationPath{owner: s, conn: c, route: route, local: route.local, gate: make(chan struct{}, 1)}
	p.gate <- struct{}{}
	err = s.Do(ctx, func(e *ServerEndpoint) error {
		if err := check(e); err != nil {
			return err
		}
		network := c.multipath.path(0).application.network
		if network == nil || network.local == route.local || network.remote.Addr().Is4() != route.local.Addr().Is4() {
			return errPathBinding
		}
		if err := h.bindConnection(route, c); err != nil {
			return err
		}
		if err := e.bindForeignWriter(c, writer, route); err != nil {
			h.unsubscribe(route)
			return err
		}
		p.addresses.Store(&pathTuple{route.local, network.remote})
		return nil
	})
	if err != nil {
		route.revoke()
		_ = source.closeHandoffRoute(context.Background(), route)
		return nil, err
	}
	return p, nil
}

// Addresses reports the handle's socket and the server address it probes,
// which is the connection's current one: a preferred-address migration moves
// staged handles with it.
func (p *MigrationPath) Addresses() (netip.AddrPort, netip.AddrPort) {
	tuple := p.addresses.Load()
	if remote := p.conn.CurrentRemoteAddr(); remote.IsValid() {
		return tuple.local, remote
	}
	return tuple.local, tuple.remote
}
func (p *MigrationPath) available(e *ServerEndpoint) error {
	if p.closed {
		return ErrPathClosed
	}
	if _, ok := e.router.entries[p.conn]; !ok {
		return ErrPathClosed
	}
	if err := p.conn.check(); err != nil {
		return err
	}
	if p.candidate != nil && p.candidate.failure != nil {
		return p.candidate.failure
	}
	if p.route.revoked.Load() {
		return ErrPathClosed
	}
	if candidate := p.candidate; candidate != nil && !candidate.committed {
		state := p.conn.multipath.path(0)
		if state == nil || state.application == nil || p.conn.multipath.abandonment(0) != nil || !state.application.ownsLocalMigration(candidate) {
			return errMigrationState
		}
		if state.peer.migrationRevoked(candidate) {
			return errMigrationState
		}
	}
	h := p.route.target
	h.mu.Lock()
	publication := h.connections[p.conn][p.route]
	var publicationErr error
	if publication != nil {
		publicationErr = publication.err
	}
	h.mu.Unlock()
	return publicationErr
}
func (p *MigrationPath) active() bool {
	c := p.conn
	if p.candidate == nil || !p.candidate.committed || p.route.revoked.Load() {
		return false
	}
	if c.multipath == nil || c.multipath.path(0) == nil || c.multipath.path(0).application == nil {
		return false
	}
	network := c.multipath.path(0).application.network
	return network != nil && network.local == p.local
}

func (p *MigrationPath) Probe(ctx context.Context) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-p.owner.Done():
		return ErrPathClosed
	case <-p.gate:
	}
	defer func() { p.gate <- struct{}{} }()
	// A candidate retries until validated, backing off (persistent); one
	// that fails anyway, its CID revoked, is replaced, and probing goes on
	// until ctx ends, as quic-go's Probe does.
	var err error
	proved := false
	for {
		proved, err = p.probeOnce(ctx)
		if !errors.Is(err, errProbeRestart) {
			break
		}
	}
	if err == nil && proved {
		return nil
	}
	err = p.finishProbe(err)
	switch {
	case ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)):
		return context.Cause(ctx)
	case errors.Is(err, errMigrationState):
		return ErrPathClosed // the path the handle migrates is gone
	}
	return err
}

// errProbeRestart asks Probe for a fresh candidate: the last one failed.
var errProbeRestart = errors.New("quic: migration probe restarts")

// probeOnce prepares a candidate if the handle has none, or replaces a
// failed one, then waits for its validation.
func (p *MigrationPath) probeOnce(ctx context.Context) (bool, error) {
	err := p.owner.Wait(ctx, func(e *ServerEndpoint) (bool, error) {
		if p.candidateLost() {
			if err := p.releaseCandidate(); err != nil {
				return true, err
			}
		}
		if err := p.available(e); err != nil {
			return true, err
		}
		if p.candidate != nil {
			if p.candidate.committed {
				if p.active() {
					return true, nil
				}
				return true, ErrPathClosed
			}
			// Validating again, as after a preferred-address move: keep
			// at it while this Probe waits.
			p.candidate.persistent = true
			return true, nil
		}
		if p.conn.pendingWrite != nil {
			return false, nil
		}
		zero := p.conn.multipath.path(0)
		if zero == nil || zero.application == nil || p.conn.multipath.abandonment(0) != nil {
			return true, ErrPathClosed // the path the handle would migrate is gone
		}
		// A canceled attempt can retain its slot until reliable CID retirement
		// fits in the send queue. Let normal output finish that cleanup first.
		for _, old := range zero.application.localMigrations {
			if old.validation.state == PathValidationFailed {
				return false, nil
			}
		}
		var err error
		p.candidate, err = p.conn.prepareLocalPathProbe(0, p.local, time.Now())
		// No spare peer CID, every candidate slot taken, or a migration
		// under way: wait for one to free up, as quic-go's Probe would.
		if errors.Is(err, errPathCIDCapacity) || errors.Is(err, errPathInitiation) {
			p.candidate = nil
			return false, nil
		}
		if err == nil {
			p.candidate.persistent = true
			tuple := p.candidate.tuple
			p.addresses.Store(&tuple)
		}
		return true, err
	})
	// Success is decided on the owner, in the same step that observes it. A
	// preferred-address commit can move the candidate and reset its validation
	// at any later step; that must not turn into cancelling it here.
	proved := false
	if err == nil {
		err = p.owner.Wait(ctx, func(e *ServerEndpoint) (bool, error) {
			if p.candidateLost() {
				return true, errProbeRestart
			}
			if err := p.available(e); err != nil {
				return true, err
			}
			candidate := p.candidate
			if candidate == nil {
				return true, errMigrationState
			}
			if candidate.committed {
				if p.active() {
					proved = true
					return true, nil
				}
				return true, ErrPathClosed
			}
			if candidate.validation.state == PathValidationFailed {
				return true, errProbeRestart
			}
			proved = candidate.validation.state == PathValidated
			if proved {
				// No Probe waits any longer: should a preferred-address
				// move reset the validation, the candidate gives up after
				// one round until the next Probe.
				candidate.persistent = false
			}
			return proved, nil
		})
	}
	return proved, err
}

// finishProbe resolves cancellation versus successful proof on the owner. A
// validated path survives caller cancellation; otherwise the candidate is
// released for later use.
func (p *MigrationPath) finishProbe(err error) error {
	validated := false
	cleanupErr := p.owner.Do(context.Background(), func(e *ServerEndpoint) error {
		candidate := p.candidate
		if p.closed {
			return ErrPathClosed
		}
		if p.available(e) == nil && candidate != nil && ((!candidate.committed && candidate.validation.state == PathValidated) || (candidate.committed && p.active())) {
			candidate.persistent = false
			validated = true
			return nil
		}
		return p.releaseCandidate()
	})
	if validated {
		return nil
	}
	if err != nil {
		return migrationPathError(err)
	}
	return migrationPathError(cleanupErr)
}

// candidateLost reports whether the handle's uncommitted candidate can no
// longer validate: it failed, the connection dropped it, or the peer revoked
// its CID. Probe replaces such a candidate rather than give up. Owner only.
func (p *MigrationPath) candidateLost() bool {
	candidate := p.candidate
	if candidate == nil || candidate.committed || p.conn.check() != nil || p.conn.multipath == nil || p.route.revoked.Load() {
		return false // available reports the handle's or connection's end, a write error's cause first
	}
	if candidate.failure != nil || candidate.validation.state == PathValidationFailed {
		return true
	}
	state := p.conn.multipath.path(0)
	if state == nil || state.application == nil || p.conn.multipath.abandonment(0) != nil {
		return false // available reports the path's own failure
	}
	return !state.application.ownsLocalMigration(candidate) || state.peer.migrationRevoked(candidate)
}

// releaseCandidate cancels the handle's uncommitted candidate, if the
// connection still owns it, and forgets it. Owner only.
func (p *MigrationPath) releaseCandidate() error {
	candidate := p.candidate
	if candidate != nil && !candidate.committed && p.conn.check() == nil && p.conn.multipath != nil {
		state := p.conn.multipath.path(0)
		if state != nil && state.application != nil && state.application.ownsLocalMigration(candidate) {
			candidate.validation.state = PathValidationFailed
			candidate.responsePending = nil
			if err := p.conn.cancelLocalMigration(0, candidate); err != nil && !errors.Is(err, ErrSendBuffer) {
				return err
			}
		}
	}
	p.candidate = nil
	return nil
}

func (p *MigrationPath) Switch() error {
	err := p.owner.Wait(context.Background(), func(e *ServerEndpoint) (bool, error) {
		// A candidate lost since its Probe must be probed again.
		if p.candidateLost() {
			return true, ErrPathNotValidated
		}
		if err := p.available(e); err != nil {
			return true, err
		}
		candidate := p.candidate
		if candidate == nil || candidate.validation.state != PathValidated {
			return true, ErrPathNotValidated
		}
		if candidate.committed {
			if p.active() {
				return true, nil
			}
			return true, ErrPathClosed
		}
		old := p.conn.multipath.path(0).application.network.local
		err := p.conn.commitLocalMigration(0, candidate, time.Now())
		if errors.Is(err, errOperationWouldBlock) {
			return false, nil
		}
		if err == nil {
			p.owner.leaveSocket(e, old, p.conn, 0)
		}
		return true, err
	})
	return migrationPathError(err)
}

func migrationPathError(err error) error {
	if errors.Is(err, ErrEndpointClosed) {
		return ErrPathClosed
	}
	return err
}

func (p *MigrationPath) Close() error {
	err := p.owner.Do(context.Background(), func(e *ServerEndpoint) error {
		if p.closed {
			return nil
		}
		if !p.conn.closed && p.active() {
			return errActiveMigrationPath
		}
		p.closed = true
		if p.conn.Draining() {
			return nil
		} // Retain CID routing until connection disposal.
		defer func() {
			if binding, ok := e.foreignWriters[p.conn][p.local]; ok && binding.route == p.route {
				e.removeForeignWriter(p.conn, p.local)
			}
		}()
		candidate := p.candidate
		if candidate != nil && !candidate.committed && p.conn.multipath != nil {
			state := p.conn.multipath.path(0)
			if state != nil && state.application != nil && state.application.ownsLocalMigration(candidate) {
				candidate.validation.state = PathValidationFailed
				candidate.failure = ErrPathClosed
				candidate.responsePending = nil
				if err := p.conn.cancelLocalMigration(0, candidate); err != nil && !errors.Is(err, ErrSendBuffer) {
					return err
				}
			}
		}
		return nil
	})
	if errors.Is(err, ErrEndpointClosed) {
		return nil
	}
	return err
}

// LoseCandidate does to the handle's validating candidate what the
// connection does to one whose peer CID was revoked: it fails and is
// cancelled. Tests use it to exercise Probe's replacement of a lost
// candidate, which nothing in the public API can force.
func (p *MigrationPath) LoseCandidate(ctx context.Context) error {
	return p.owner.Do(ctx, func(e *ServerEndpoint) error {
		candidate := p.candidate
		if candidate == nil || candidate.committed || candidate.validation.state != PathValidating {
			return errMigrationState
		}
		candidate.validation.state = PathValidationFailed
		candidate.failure = errMigrationState
		candidate.responsePending = nil
		candidate.responseTail = pathResponseQueue{}
		if err := p.conn.cancelLocalMigration(0, candidate); err != nil && !errors.Is(err, ErrSendBuffer) {
			return err
		}
		return nil
	})
}
