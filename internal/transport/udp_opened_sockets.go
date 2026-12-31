package transport

import "net/netip"

// openedSocket names the connection and path that a socket was opened for.
type openedSocket struct {
	conn *Conn
	path uint64
	left bool // the path has moved to another socket
	// pending: a Migrate opened it and hasn't finished, so may yet close it.
	pending bool
}

// recordOpened records what a socket was opened for. Owner only.
func (s *UDPServer) recordOpened(address netip.AddrPort, by openedSocket) {
	if s.opened == nil {
		s.opened = make(map[netip.AddrPort]openedSocket)
	}
	s.opened[address] = by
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

// leaveSocket notes that c's path has moved from local, and closes the sockets
// that nothing needs now. A Transport's own socket stays, and so does the
// first of an endpoint that can take more clients, unless it can close at
// once. Owner only.
func (s *UDPServer) leaveSocket(e *ServerEndpoint, local netip.AddrPort, c *Conn, path uint64) {
	// A wildcard socket carries local when packet info names it.
	if socket := registeredSocket(e.locals, e.v6Only, local); socket.IsValid() {
		if _, ok := s.opened[socket]; !ok && e.closeWhenIdle {
			s.recordOpened(socket, openedSocket{conn: c, path: path})
		}
		if by, ok := s.opened[socket]; ok {
			by.left = true
			s.opened[socket] = by
		} else {
			s.removeUnusedMigrationSocket(e, socket)
		}
	}
	s.closeOpened(e)
}

// closeOpened closes the opened sockets whose path has left them, or whose
// connection is gone, and that nothing else uses. A peer can reach any socket
// of an endpoint that listens, so another connection may: then the socket
// waits for a later call, as when that one goes. Owner only.
func (s *UDPServer) closeOpened(e *ServerEndpoint) {
	for address, by := range s.opened {
		if _, ok := e.router.entries[by.conn]; !ok {
			by.conn, by.left = nil, true // don't hold on to the connection
			s.opened[address] = by
		}
		switch {
		case !by.left:
		case !e.locals[address]:
			delete(s.opened, address) // its reader failed
		case s.spareSocket(e, address):
			s.removeUnusedMigrationSocket(e, address)
		}
	}
}

// spareSocket reports whether an endpoint without the socket at address would
// have one besides those that additional paths use. The last socket can't be removed
// alone, so without a spare such a path couldn't close.
func (s *UDPServer) spareSocket(e *ServerEndpoint, address netip.AddrPort) bool {
	for local := range e.locals {
		if by := s.opened[local]; local != address && !by.pending && (by.left || by.path == 0) {
			return true
		}
	}
	return false
}
