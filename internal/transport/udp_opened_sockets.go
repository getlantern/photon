package transport

import "net/netip"

// openedSocket names the connection and path that a socket was opened for.
type openedSocket struct {
	conn *Conn
	path uint64
}

// keepOpened records that a socket opened for a path is now in use there, and
// closes one that Switch left the same path with (leaveOpened). Owner only.
func (s *UDPServer) keepOpened(e *ServerEndpoint, address netip.AddrPort, by openedSocket) {
	for other, owner := range s.opened {
		if owner == by && other != address {
			s.removeUnusedMigrationSocket(e, other)
		}
	}
	if s.opened == nil {
		s.opened = make(map[netip.AddrPort]openedSocket)
	}
	s.opened[address] = by
	if _, ok := e.router.entries[by.conn]; !ok {
		s.openedOrphans = true
	}
}

// leaveOpened closes a socket opened here that a path has left for another
// owner's. If the first socket is gone it may be the only one besides those of
// other paths, which couldn't close without it, so it stays until the path's
// next Migrate opens another. Owner only.
func (s *UDPServer) leaveOpened(e *ServerEndpoint, local netip.AddrPort) {
	if _, ok := s.opened[local]; ok && e.locals[e.local] {
		s.removeUnusedMigrationSocket(e, local)
	}
}

// closeOrphans closes the sockets opened for connections that are gone. One
// that another connection uses, as a peer can reach any socket of an endpoint
// that listens, waits for the next connection to go. Owner only.
func (s *UDPServer) closeOrphans(e *ServerEndpoint) {
	if !s.openedOrphans {
		return
	}
	s.openedOrphans = false
	for address, by := range s.opened {
		if _, ok := e.router.entries[by.conn]; ok {
			continue
		}
		if !e.locals[address] {
			delete(s.opened, address) // its reader failed
			continue
		}
		s.opened[address] = openedSocket{} // don't hold on to the connection
		s.removeUnusedMigrationSocket(e, address)
	}
}
