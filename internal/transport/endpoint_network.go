package transport

import (
	"errors"
	"net/netip"
)

// bindNetworkOwner installs address-aware processing before the socket actor
// starts. A wildcard address is accepted only with packet info, which binds
// each datagram to the concrete address it reached; connections on it get
// their owners once that address is known. This endpoint owns a fixed set of
// sockets; output selecting an unregistered tuple is rejected.
func (e *ServerEndpoint) bindNetworkOwner(addresses ...netip.AddrPort) error {
	if len(addresses) == 0 {
		return errors.New("quic: no socket addresses")
	}
	locals := make(map[netip.AddrPort]bool)
	for _, address := range addresses {
		local := canonicalPeer(address)
		if local.Addr().IsUnspecified() && e.packetInfo && local.Port() != 0 {
			// Packet info names each datagram's concrete destination.
		} else if tuple, err := canonicalPathTuple(address, address); err != nil {
			return err
		} else {
			local = tuple.local
		}
		if locals[local] {
			return errors.New("quic: duplicate socket address")
		}
		locals[local] = true
	}
	for _, preferred := range e.config.PreferredAddresses {
		if !locals[canonicalPeer(preferred)] {
			return errors.New("quic: preferred address has no registered socket")
		}
	}
	local := canonicalPeer(addresses[0])
	owners := make(map[*Conn]*networkOwner)
	if !local.Addr().IsUnspecified() {
		for _, c := range e.conns {
			owner, err := newNetworkOwner(c, local, e.router.entries[c].peer)
			if err != nil {
				return err
			}
			owners[c] = owner
		}
	}
	e.config.allowActiveMigration = e.config.EnableMigration
	e.config.preferredSocketsReady = len(e.config.PreferredAddresses) > 0
	e.local = local
	e.locals = locals
	e.socketsVersion++
	e.networks = owners
	return nil
}
