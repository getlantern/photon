package transport

import (
	"context"
	"errors"

	"github.com/getlantern/photon/internal/wire"
)

// abandonRequestedPath is a local policy operation. Rejection must leave the
// connection and queues untouched, unlike a fatal network-path failure.
func (c *Conn) abandonRequestedPath(id uint64) error {
	if err := c.check(); err != nil {
		return err
	}
	p := c.multipath
	if p == nil || !c.confirmed {
		return ErrHandshakeUnconfirmed
	}
	if p.abandonment(id) != nil {
		return nil
	}
	source := p.path(id)
	if id > p.localMax || id > p.peerMax || source == nil || source.application == nil {
		return errors.New("quic: unknown active path")
	}
	if len(p.abandoned) >= maxAbandonedPaths {
		return errPathCIDCapacity
	}
	var dest uint64
	found, silent := false, false
	for candidate, state := range p.all() {
		app := state.application
		if candidate == id || p.abandonment(candidate) != nil || app == nil || app.network == nil || !state.usable() {
			continue
		}
		// Confirmation establishes the primary path. Additional paths require
		// their own completed reachability/MTU validation before a planned handoff.
		if candidate != 0 && app.validation.state != PathValidated {
			continue
		}
		// One that is answering, if any (path_silent.go).
		quiet := app.silent()
		if !found || silent && !quiet || silent == quiet && candidate < dest {
			dest, found, silent = candidate, true, quiet
		}
	}
	if !found {
		return errors.New("quic: abandoning path requires a validated alternative")
	}
	// Preflight above makes beginAbandon infallible after queue admission.
	if err := c.queueFrameOnPath(dest, wire.PathAbandonFrame{PathID: id, ErrorCode: wire.PathAbandonApplication}); err != nil {
		return err
	}
	if _, err := p.beginAbandon(id); err != nil {
		return c.fail(err)
	}
	c.evacuatePathTo(id, dest)
	c.endPath(id, ErrPathClosed)
	return nil
}

// AbandonPath changes only this connection's path state; shared UDP sockets
// stay open for other connections and retained in-flight packets.
func (s *UDPServer) AbandonPath(ctx context.Context, c *Conn, id uint64) error {
	return s.Do(ctx, func(e *ServerEndpoint) error {
		if _, ok := e.router.entries[c]; !ok || e.networks[c] == nil {
			return errConnectionOwner
		}
		return c.abandonRequestedPath(id)
	})
}
