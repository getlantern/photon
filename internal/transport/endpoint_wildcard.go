package transport

import "net/netip"

// A wildcard socket (0.0.0.0:P or [::]:P) is registered in an endpoint's
// locals only when packet info reports each datagram's destination, so every
// path through it is bound to the concrete address the peer reached.

// registeredSocket is the address of the registered socket that carries the
// concrete address local: its own, or a wildcard socket on its port and
// family. A [::] socket carries IPv4 addresses too unless v6Only marks it
// IPv6-only. An unspecified, multicast or limited-broadcast address is never
// carried: it can't be a path's end.
func registeredSocket(locals, v6Only map[netip.AddrPort]bool, local netip.AddrPort) netip.AddrPort {
	if !local.IsValid() || local.Addr().IsUnspecified() || local.Addr().IsMulticast() || local.Addr() == limitedBroadcast {
		return netip.AddrPort{}
	}
	if locals[local] {
		return local
	}
	if len(locals) == 0 {
		return netip.AddrPort{}
	}
	if local.Addr().Is4() {
		if v4 := netip.AddrPortFrom(netip.IPv4Unspecified(), local.Port()); locals[v4] {
			return v4
		}
	}
	if v6 := netip.AddrPortFrom(netip.IPv6Unspecified(), local.Port()); locals[v6] && (local.Addr().Is6() || !v6Only[v6]) {
		return v6
	}
	return netip.AddrPort{}
}

// coveredLocal reports whether a registered socket carries local.
func coveredLocal(locals, v6Only map[netip.AddrPort]bool, local netip.AddrPort) bool {
	return registeredSocket(locals, v6Only, local).IsValid()
}

func (e *ServerEndpoint) coveredLocal(local netip.AddrPort) bool {
	m := &e.coveredMemo
	if m.valid && m.local == local && m.version == e.socketsVersion && m.locals == len(e.locals) && m.v6Only == len(e.v6Only) {
		return m.covered
	}
	covered := coveredLocal(e.locals, e.v6Only, local)
	*m = coveredLocalMemo{valid: true, local: local, version: e.socketsVersion, locals: len(e.locals), v6Only: len(e.v6Only), covered: covered}
	return covered
}

// coveredLocalMemo is coveredLocal's last answer: every packet a socket
// delivers asks it for the same local address. socketsVersion changes with
// the registered sockets; the sizes catch a test editing the maps directly.
type coveredLocalMemo struct {
	local          netip.AddrPort
	version        uint64
	locals, v6Only int
	covered, valid bool
}

// limitedBroadcast reaches a wildcard socket but can't be a reply's source.
var limitedBroadcast = netip.AddrFrom4([4]byte{255, 255, 255, 255})

// socketCovers reports whether the socket bound to socket carries local,
// with registeredSocket's precedence: a concrete socket for local, then an
// IPv4 wildcard, then a dual-stack [::] one. socket itself may already be
// gone from locals, as when failLocalSocket asks.
func (e *ServerEndpoint) socketCovers(socket, local netip.AddrPort) bool {
	if socket == local {
		return true
	}
	if !socket.Addr().IsUnspecified() || socket.Port() != local.Port() || !local.IsValid() || local.Addr().IsUnspecified() || e.locals[local] {
		return false
	}
	if socket.Addr().Is4() {
		return local.Addr().Is4()
	}
	if local.Addr().Is6() {
		return true
	}
	return !e.v6Only[socket] && !e.locals[netip.AddrPortFrom(netip.IPv4Unspecified(), local.Port())]
}

// ownsTuple reports whether output on tuple can leave through one of the
// endpoint's sockets. A connection without a network owner sends on e.local.
func (e *ServerEndpoint) ownsTuple(c *Conn, tuple pathTuple) bool {
	return e.networks[c] == nil || e.coveredLocal(tuple.local)
}

// bindLearnedOwner gives c, a client dialed through a wildcard socket, its
// network owner once a datagram names the local address it reached. Only the
// dialed peer can bind it: the first datagram isn't authenticated yet, and
// another source must not choose the path the owner starts from.
func (e *ServerEndpoint) bindLearnedOwner(c *Conn, local, peer netip.AddrPort) {
	route, ok := e.router.entries[c]
	if !ok || !e.local.Addr().IsUnspecified() || c.multipath != nil || canonicalPeer(peer) != route.peer || !e.socketCovers(e.local, canonicalPeer(local)) {
		return
	}
	if owner, err := newNetworkOwner(c, local, peer); err == nil {
		e.networks[c] = owner
	}
}

// SupportsPacketInfo reports whether wildcard sockets can learn each
// datagram's destination here, giving them the path engine.
const SupportsPacketInfo = udpSupportsPacketInfo
