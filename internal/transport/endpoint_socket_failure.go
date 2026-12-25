package transport

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// shutDown reports whether cause is the endpoint's own shutdown, which closes
// the sockets, or ends a borrowed one's calls with a deadline. The connections
// then end without a failure.
func (e *ServerEndpoint) shutDown(cause error) bool {
	return (errors.Is(cause, net.ErrClosed) || errors.Is(cause, os.ErrDeadlineExceeded)) && e.runtime != nil && e.runtime.stopping()
}

// failLocalSocket runs on the serialized owner after a reader terminates. All
// affected paths are stopped before evacuation, so data cannot move from one
// failed path onto another path backed by the same failed socket.
func (e *ServerEndpoint) failLocalSocket(local netip.AddrPort, cause error) {
	if e.shutDown(cause) {
		return
	}
	local = canonicalPeer(local)
	if e.networks != nil && !e.locals[local] {
		return // An explicit removal may precede its reader's terminal event.
	}
	delete(e.locals, local)
	e.socketsVersion++
	for _, c := range append([]*Conn(nil), e.conns...) {
		owner := e.networks[c]
		if owner == nil {
			// Without address-aware ownership every connection uses the one
			// socket. With it, only a client dialed through a wildcard socket
			// lacks an owner, until its first reply, and it sends on e.local.
			if e.networks == nil || local == e.local {
				c.fail(cause)
				e.Remove(c)
			}
			continue
		}
		if c.multipath == nil {
			if e.socketCovers(local, owner.primary.local) {
				c.fail(cause)
				e.Remove(c)
			}
			continue
		}
		if c.Closing() {
			if c.closing.network != nil && e.socketCovers(local, c.closing.network.local) {
				e.Remove(c)
			}
			continue
		}
		if c.Draining() {
			continue
		}
		if err := e.serviceLocalMigrations(c, time.Now()); err != nil {
			c.fail(err)
			e.Remove(c)
			continue
		}
		// Paths whose own socket went earlier go with the ones on this, so
		// none of them is chosen to carry on.
		var affected []uint64
		found := false
		for id, state := range c.multipath.all() {
			app := state.application
			// Peer-initiated preferred migration can use a different local
			// socket from the established path. Cancel it before scheduling
			// can emit another probe through the failed socket. The normal
			// probe scheduler retires any used reservation, retrying on pressure.
			if app != nil && app.migration != nil && app.migration.candidate != nil && e.socketCovers(local, app.migration.candidate.tuple.local) {
				app.migration.candidate = nil
			}
			if app != nil && app.migration != nil {
				app.migration.responders = slices.DeleteFunc(app.migration.responders, func(r *migrationCandidate) bool { return e.socketCovers(local, r.tuple.local) })
			}
			if c.multipath.abandonment(id) == nil && app != nil && app.network != nil {
				if e.socketCovers(local, app.network.local) {
					found = true
					affected = append(affected, id)
				} else if !e.localSocketAvailable(c, app.network.local) {
					affected = append(affected, id)
				}
			}
		}
		if !found {
			continue
		}
		e.failPaths(c, affected, cause)
	}
}

// failPaths abandons c's affected paths, whose socket or route has failed,
// and moves what they carried to a surviving path. Without one it removes c.
func (e *ServerEndpoint) failPaths(c *Conn, affected []uint64, cause error) {
	if !c.abandonFailedPaths(affected) {
		c.fail(cause)
		e.Remove(c)
		return
	}
	e.sync(c)
}

// abandonFailedPaths reports false when no usable path is left or a path
// can't be abandoned; the connection can't go on then.
func (c *Conn) abandonFailedPaths(affected []uint64) bool {
	// All stop first, so none is chosen to carry another's data.
	for _, id := range affected {
		if _, err := c.multipath.stop(id); err != nil {
			return false
		}
	}
	dest, ok := c.survivingPath(^uint64(0))
	if !ok {
		return false
	}
	for _, id := range affected {
		if err := c.queueFrameOnPath(dest, wire.PathAbandonFrame{PathID: id, ErrorCode: wire.PathAbandonUnstable}); err != nil {
			return false
		}
		if _, err := c.multipath.beginAbandon(id); err != nil {
			return false
		}
		if err := c.evacuatePath(id); err != nil {
			return false
		}
	}
	return true
}

// failOverWrite handles a write from tuple that failed for good, keeping c if
// another path is usable. A write may be the first to find a socket closed
// or, when an interface goes away, a network unreachable, which reads never
// report. It reports false, having changed nothing, if the write wasn't on
// one of c's paths or no usable path would be left.
func (e *ServerEndpoint) failOverWrite(c *Conn, tuple pathTuple, cause error) bool {
	if c.multipath == nil || c.closed || c.err != nil || c.Closing() || c.Draining() {
		return false
	}
	if e.shutDown(cause) {
		return true // its paths needn't fail over: Close ends it
	}
	closed := errors.Is(cause, net.ErrClosed)
	if closed {
		if socket := registeredSocket(e.locals, e.v6Only, tuple.local); socket.IsValid() {
			// What the reader is about to report, for every connection on
			// the socket. Its probes and responders go too: a write of
			// theirs would fail next.
			e.failLocalSocket(socket, cause)
			return true
		}
	}
	// Paths whose socket is gone go with the failed one, so none of them is
	// chosen to carry on.
	var affected []uint64
	found, survivor := false, false
	for id, state := range c.multipath.all() {
		app := state.application
		if app == nil {
			continue
		}
		n := app.network
		if n != nil && *n == tuple {
			found = true
		}
		switch {
		case c.multipath.abandonment(id) != nil:
			// A write already under way when its path was abandoned.
		case n != nil && (*n == tuple || closed && n.local == tuple.local || !e.localSocketAvailable(c, n.local)):
			affected = append(affected, id)
		case state.usable():
			survivor = true
		}
	}
	if !found || !survivor {
		return false
	}
	if len(affected) != 0 {
		e.failPaths(c, affected, cause)
	}
	return true
}
