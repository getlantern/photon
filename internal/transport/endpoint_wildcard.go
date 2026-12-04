package transport

import "net/netip"

// A wildcard socket (0.0.0.0:P or [::]:P) is registered in an endpoint's
// locals only when packet info reports each datagram's destination, so every
// path through it is bound to the concrete address the peer reached.

// coveredLocal reports whether locals has a socket for the concrete address
// local: its own, or a wildcard socket on its port and family. A dual-stack
// [::] socket covers IPv4 addresses too. An unspecified address is never
// covered: it names a socket, not a path's end.
func coveredLocal(locals map[netip.AddrPort]bool, local netip.AddrPort) bool {
	if !local.IsValid() || local.Addr().IsUnspecified() || local.Addr().IsMulticast() || local.Addr() == limitedBroadcast {
		return false
	}
	if locals[local] {
		return true
	}
	if len(locals) == 0 {
		return false
	}
	if locals[netip.AddrPortFrom(netip.IPv6Unspecified(), local.Port())] {
		return true
	}
	return local.Addr().Is4() && locals[netip.AddrPortFrom(netip.IPv4Unspecified(), local.Port())]
}

// limitedBroadcast reaches a wildcard socket but can't be a reply's source.
var limitedBroadcast = netip.AddrFrom4([4]byte{255, 255, 255, 255})

// socketCovers reports whether the socket bound to socket carries local.
func socketCovers(socket, local netip.AddrPort) bool {
	if socket == local {
		return true
	}
	if !socket.Addr().IsUnspecified() || socket.Port() != local.Port() || !local.IsValid() || local.Addr().IsUnspecified() {
		return false
	}
	return socket.Addr().Is6() || local.Addr().Is4()
}

// wildcardSocket is the registered wildcard socket that carries local, if any.
func (s *UDPServer) wildcardSocket(local netip.AddrPort) netip.AddrPort {
	if !s.packetInfo || !local.IsValid() || local.Addr().IsUnspecified() {
		return netip.AddrPort{}
	}
	if local.Addr().Is4() {
		if v4 := netip.AddrPortFrom(netip.IPv4Unspecified(), local.Port()); s.sockets[v4] != nil {
			return v4
		}
	}
	if v6 := netip.AddrPortFrom(netip.IPv6Unspecified(), local.Port()); s.sockets[v6] != nil {
		return v6
	}
	return netip.AddrPort{}
}

// ownsTuple reports whether output on tuple can leave through one of the
// endpoint's sockets. A connection without a network owner sends on e.local.
func (e *ServerEndpoint) ownsTuple(c *Conn, tuple pathTuple) bool {
	return e.networks[c] == nil || coveredLocal(e.locals, tuple.local)
}

// bindLearnedOwner gives c, a client dialed through a wildcard socket, its
// network owner once a datagram names the local address it reached. Only the
// dialed peer can bind it: the first datagram isn't authenticated yet, and
// another source must not choose the path the owner starts from.
func (e *ServerEndpoint) bindLearnedOwner(c *Conn, local, peer netip.AddrPort) {
	route, ok := e.router.entries[c]
	if !ok || !e.local.Addr().IsUnspecified() || c.multipath != nil || canonicalPeer(peer) != route.peer || !socketCovers(e.local, canonicalPeer(local)) {
		return
	}
	if owner, err := newNetworkOwner(c, local, peer); err == nil {
		e.networks[c] = owner
	}
}

// SupportsPacketInfo reports whether wildcard sockets can learn each
// datagram's destination here, giving them the path engine.
const SupportsPacketInfo = udpSupportsPacketInfo
