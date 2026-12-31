package transport

import "net/netip"

// openedSocket names the connection and path that a socket was opened for.
type openedSocket struct {
	conn *Conn
	path uint64
}

// recordOpened records what a socket was opened for. Owner only.
func (s *UDPServer) recordOpened(address netip.AddrPort, by openedSocket) {
	if s.opened == nil {
		s.opened = make(map[netip.AddrPort]openedSocket)
	}
	s.opened[address] = by
}

// closeSpares closes a socket that leaveOpened kept for c's path id, which now
// has the one bound to address. Owner only.
func (s *UDPServer) closeSpares(e *ServerEndpoint, address netip.AddrPort, c *Conn, id uint64) {
	for other, by := range s.opened {
		if by == (openedSocket{c, id}) && other != address {
			s.removeUnusedMigrationSocket(e, other)
		}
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
