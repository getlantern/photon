package transport

import (
	"bytes"
	"net/netip"
	"time"
)

// packetTooBig is an ICMP Packet Too Big for one of a socket's datagrams:
// where the datagram was going, the largest UDP payload the reporting hop
// says fits, and the start of the datagram it quotes. Nothing in it is
// trusted until a path's owner matches the quote (packetTooBig on Conn).
type packetTooBig struct {
	peer   netip.AddrPort
	source netip.Addr // the address the quoted datagram left from, where packet info names it
	limit  int
	quoted [packetTooBigQuote]byte
	n      int
}

// packetTooBigQuote is enough of a quoted QUIC packet to read its
// destination connection ID: a long header's first six bytes and 20 more.
const packetTooBigQuote = 26

// packetTooBigRate bounds the messages an endpoint matches per second: each
// is checked against every connection, and anyone can send them.
const packetTooBigRate = 64

// deliverPacketTooBig queues a message for every owner behind the socket's
// reader: the quote names the peer's connection ID, which the shard router
// can't map. A full queue drops it; probing still finds the size.
func (s *UDPServer) deliverPacketTooBig(local netip.AddrPort, notice packetTooBig) {
	// Bound the fan-out too, before every shard's queue pays for a message.
	s.tooBigMu.Lock()
	now := time.Now()
	if now.Sub(s.tooBigWindow) >= time.Second {
		s.tooBigWindow, s.tooBigCount = now, 0
	}
	allowed := s.tooBigCount < packetTooBigRate
	s.tooBigCount++
	s.tooBigMu.Unlock()
	if !allowed {
		return
	}
	// A wildcard socket's paths each have a concrete local address. Packet
	// info names the one the quoted datagram left from, so the message
	// matches only that path's tuple, not another address's on the port.
	if local.Addr().IsUnspecified() && notice.source.IsValid() {
		local = netip.AddrPortFrom(notice.source, local.Port())
	}
	if s.shards == nil {
		s.packets.push(receivedUDP{local: local, peer: notice.peer, tooBig: &notice})
		return
	}
	for _, shard := range s.shards.servers {
		copied := notice
		shard.packets.push(receivedUDP{local: local, peer: notice.peer, tooBig: &copied})
	}
}

// handlePacketTooBig applies a message that reached local to the path it
// names, returning that path's connection.
func (e *ServerEndpoint) handlePacketTooBig(local netip.AddrPort, notice *packetTooBig, now time.Time) *Conn {
	if now.Sub(e.tooBigWindow) >= time.Second {
		e.tooBigWindow, e.tooBigCount = now, 0
	}
	if e.tooBigCount >= packetTooBigRate {
		return nil
	}
	e.tooBigCount++
	for _, c := range e.conns {
		if c.packetTooBig(local, notice.peer, notice.limit, notice.quoted[:notice.n], now) {
			return c
		}
	}
	return nil
}

// packetTooBig applies a Packet Too Big to the path that sent the datagram
// it quotes. RFC 9000 §14.2.1 asks for the message to be validated against
// an off-path forger: the datagram's addresses must be the path's, and its
// destination connection ID one this path sent to, which only those who see
// the path's packets know. A limit below 1200 is ignored, as §14.2.1 requires.
func (c *Conn) packetTooBig(local, peer netip.AddrPort, limit int, quoted []byte, now time.Time) bool {
	p := c.multipath
	if p == nil || c.closed || c.err != nil || limit < minimumQUICMTU {
		return false
	}
	local = canonicalPeer(local)
	for id, state := range p.all() {
		a := state.application
		if a == nil || a.network == nil || a.mtu == nil || p.abandonment(id) != nil {
			continue
		}
		if a.network.remote != peer || a.network.local.Port() != local.Port() ||
			!local.Addr().IsUnspecified() && a.network.local.Addr() != local.Addr() {
			continue
		}
		if !p.quotesPeerCID(id, quoted) {
			continue
		}
		c.applyPacketTooBig(id, a, limit, now)
		return true
	}
	return false
}

// quotesPeerCID reports whether quoted, the start of a QUIC packet, is
// addressed to a connection ID the peer issued for path id.
func (p *pathCIDs) quotesPeerCID(id uint64, quoted []byte) bool {
	if len(quoted) == 0 {
		return false
	}
	for cid, binding := range p.peerByCID {
		// An empty CID would match any quote. Multipath peer CIDs are never
		// empty (newPathCIDs), but the check mustn't depend on it.
		if binding.path == id && len(cid) != 0 && quotesDestinationCID(quoted, []byte(cid)) {
			return true
		}
	}
	return false
}

func quotesDestinationCID(quoted, cid []byte) bool {
	if quoted[0]&0x80 != 0 {
		return len(quoted) >= 6+len(cid) && int(quoted[5]) == len(cid) && bytes.Equal(quoted[6:6+len(cid)], cid)
	}
	return len(quoted) >= 1+len(cid) && bytes.Equal(quoted[1:1+len(cid)], cid)
}

// applyPacketTooBig takes limit as the most this path can carry. Above the
// confirmed size it only lowers the search's bound, dropping an attempt at a
// larger size. Below it, the confirmed size no longer fits: the path falls
// back to the minimum and probes limit at once, as RFC 8899 §4.6.2 has a
// validated message reduce the size without waiting for losses.
func (c *Conn) applyPacketTooBig(id uint64, a *pathApplication, limit int, now time.Time) {
	m := a.mtu
	if limit >= m.upper {
		return
	}
	a.mtuTooBig++
	c.multipath.forgetMTUFrom(a, limit+1)
	if limit < m.confirmed {
		// No baseline revalidation, unlike a black hole: the hop that
		// reported the limit forwarded the datagram that far, and a probe
		// at the limit, sent at once, checks the path end to end.
		a.resetMTU()
		if m.fixed {
			// A fixed size is never probed, so take the reported limit as
			// it is rather than leave the path at the minimum.
			m.confirmed = limit
		} else {
			m.hint = limit
		}
	} else if m.candidate > limit {
		m.clearAttempts()
	}
	m.upper = limit
	a.mtuNextProbe = now
	a.updateMTURaise(now)
	c.armPathRecovery(id, now)
}
