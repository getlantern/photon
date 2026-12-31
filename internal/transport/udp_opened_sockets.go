package transport

import (
	"net/netip"
	"time"
)

// openedSocket names the connection and path that a socket was opened for.
type openedSocket struct {
	conn *Conn // nil once it is gone
	path uint64
	// pending: the Migrate or OpenPath that opened it hasn't finished, so may
	// yet close it.
	pending bool
	closed  bool // Path.Close, or an OpenPath that failed, is done with it
}

// recordOpened records what a socket was opened for, unless the application
// owns it: that one is never closed here, so looking at it again is no use.
// Owner only.
func (s *UDPServer) recordOpened(address netip.AddrPort, by openedSocket) {
	if s.borrowedSocket != nil && address == s.primaryAddress {
		return
	}
	if s.opened == nil {
		s.opened = make(map[netip.AddrPort]openedSocket)
	}
	s.opened[address] = by
}

// openingFailed undoes an OpenPath that failed: it gives up c's path, if there
// is one yet, and the socket at address, unless something else has come to use
// that. Owner only.
func (s *UDPServer) openingFailed(e *ServerEndpoint, c *Conn, path uint64, address netip.AddrPort) error {
	if _, ok := e.router.entries[c]; ok && c.multipath != nil && !c.Closing() && !c.Draining() && c.multipath.abandonment(path) == nil {
		if state := c.multipath.path(path); state != nil && state.application != nil && state.application.network != nil && state.application.network.local == address {
			// Those whose own socket has gone can't carry on for it.
			affected := []uint64{path}
			for id, state := range c.multipath.all() {
				if app := state.application; id != path && c.multipath.abandonment(id) == nil && app != nil && app.network != nil && !e.localSocketAvailable(c, app.network.local) {
					affected = append(affected, id)
				}
			}
			e.failPaths(c, affected, errSocketRemoved)
		}
	}
	s.releaseOpened(e, address, true)
	return nil
}

// releaseOpened closes the socket at address, whose opening call failed, now or
// once nothing uses it. Since it was registered, another path or connection may
// have moved to it. closed: its own path won't use it again. Owner only.
func (s *UDPServer) releaseOpened(e *ServerEndpoint, address netip.AddrPort, closed bool) {
	if by, ok := s.opened[address]; ok {
		by.pending, by.closed = false, closed
		s.opened[address] = by
	}
	s.removeUnusedMigrationSocket(e, address)
	s.closeOpened(e) // looks again later if something uses it
}

// migrated notes that c's path has moved from old to the socket at address,
// which a Migrate opened. The path may have left that one too by now, by a
// Switch. Owner only.
func (s *UDPServer) migrated(e *ServerEndpoint, old, address netip.AddrPort, c *Conn, path uint64) {
	if by, ok := s.opened[address]; ok {
		by.pending = false
		s.opened[address] = by
	}
	s.leaveSocket(e, old, c, path)
}

// leaveSocket closes the sockets that nothing needs now that c's path has
// moved from local. That one stays open briefly for packets on their way to it.
// A Transport's own socket stays, and so does the first of an endpoint that can
// take more clients, if it is still in use. Owner only.
func (s *UDPServer) leaveSocket(e *ServerEndpoint, local netip.AddrPort, c *Conn, path uint64) {
	// A wildcard socket carries local when packet info names it.
	if socket := registeredSocket(e.locals, e.v6Only, local); socket.IsValid() {
		needed, late := s.migrationSocketUse(e, socket, time.Now())
		if _, ok := s.opened[socket]; !ok && (e.closeWhenIdle || !needed && !late.IsZero()) {
			s.recordOpened(socket, openedSocket{conn: c, path: path})
		} else if !ok {
			s.removeUnusedMigrationSocket(e, socket)
		}
	}
	s.closeOpened(e)
}

// closeOpened closes the opened sockets that the path they were opened for no
// longer uses, and nothing else does. A peer can reach any socket of an
// endpoint that listens, so another connection may, or another path's probe:
// then the owner looks again from time to time. Owner only.
func (s *UDPServer) closeOpened(e *ServerEndpoint) { s.reviewSockets(e, openedReview) }

// reviewSockets is closeOpened, looking again after wait if need be.
func (s *UDPServer) reviewSockets(e *ServerEndpoint, wait time.Duration) {
	s.reviewOpened, s.reviewWait = time.Time{}, wait
	for address, by := range s.opened {
		if _, ok := e.router.entries[by.conn]; !ok && by.conn != nil {
			by.conn = nil // don't hold on to it
			s.opened[address] = by
		}
		if !e.locals[address] {
			delete(s.opened, address) // its reader failed
		} else if s.socketLeft(e, address, by) && s.spareSocket(e, address) {
			now := time.Now()
			needed, next := s.migrationSocketUse(e, address, now)
			if !needed && next.IsZero() {
				_ = s.removeSocketOnOwner(e, address)
			}
			if !e.locals[address] {
				continue
			}
			if next.IsZero() {
				next = now.Add(wait)
			}
			if s.reviewOpened.IsZero() || next.Before(s.reviewOpened) {
				s.reviewOpened = next
			}
		}
	}
}

// lateSocket finds the socket to close to make room for another: the one, if
// any, that is kept only for late packets and has the least time left.
func (s *UDPServer) lateSocket(e *ServerEndpoint) (oldest netip.AddrPort) {
	var until time.Time
	now := time.Now()
	for address, by := range s.opened {
		if !e.locals[address] || !s.socketLeft(e, address, by) || !s.spareSocket(e, address) {
			continue
		}
		if needed, late := s.migrationSocketUse(e, address, now); !needed && (!oldest.IsValid() || late.Before(until)) {
			oldest, until = address, late
		}
	}
	return oldest
}

// openedReview is how long a socket that is done with but still in use waits
// before the owner checks it again: that costs a wakeup and a pass over the
// endpoint's connections. Each further wait is twice the last, up to
// maxOpenedReview, since a probe ends soon, but a path may stay as long as its
// connection.
const (
	openedReview    = time.Second
	maxOpenedReview = time.Minute
)

// socketLeft reports whether the path that a socket was opened for is done
// with it. An abandoned path stays where it was, so it keeps the socket until
// Path.Close, as AbandonPath says.
func (s *UDPServer) socketLeft(e *ServerEndpoint, address netip.AddrPort, by openedSocket) bool {
	if by.conn == nil || by.closed {
		return true
	}
	local, _, ok := by.conn.CurrentPathAddresses(by.path)
	return ok && !by.pending && !e.socketCovers(address, local)
}

// spareSocket reports whether an endpoint without the socket at address would
// have one besides those that additional paths use. The last socket can't be
// removed alone, so without a spare such a path couldn't close. One that a
// call in progress may close is none.
func (s *UDPServer) spareSocket(e *ServerEndpoint, address netip.AddrPort) bool {
	for local := range e.locals {
		if by, opened := s.opened[local]; local != address && (!opened || !by.pending && (by.path == 0 || s.socketLeft(e, local, by))) {
			return true
		}
	}
	return false
}
