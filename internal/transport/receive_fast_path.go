package transport

import "net/netip"

// The owner's fast path for established flows (docs/RECEIVE_FAST_PATH.md).
// The owner remembers the last short-header datagram the generic chain
// routed to a connection that authenticated it. A datagram with the same
// addresses and destination CID, while nothing the routing read has changed,
// skips the routing and goes to receiveKnownDatagram, which the generic
// chain's known-connection branch also calls.

// flowEntry is the remembered flow, and what its routing depended on.
type flowEntry struct {
	conn           *Conn
	local, peer    netip.AddrPort
	dcid           [20]byte
	n              int
	idsVersion     uint64
	socketsVersion uint64
	locals, v6Only int
}

// fastFlow reports whether p belongs to the remembered flow, with the
// routing that sent its flow there still valid: then the generic chain's
// forwarding, raw capture, socket coverage and router lookups would all
// give the same answer.
func (s *UDPServer) fastFlow(p *receivedUDP) bool {
	f := &s.flow
	c := f.conn
	if c == nil || c.closed || p.err != nil || p.forwarded || p.tooBig != nil {
		return false
	}
	e, data := s.endpoint, p.data
	r := e.router
	if len(data) == 0 || data[0]&0x80 != 0 || len(data) < 1+f.n {
		return false // only short headers; the CID length is the router's
	}
	if p.local != f.local || p.peer != f.peer || string(data[1:1+f.n]) != string(f.dcid[:f.n]) {
		return false
	}
	if r.idsVersion != f.idsVersion || e.socketsVersion != f.socketsVersion || len(e.locals) != f.locals || len(e.v6Only) != f.v6Only {
		return false
	}
	if e.closed || e.networks == nil || len(r.foreignIDs) != 0 || len(r.forwardRegistrations) != 0 {
		return false
	}
	// captureNonQUIC takes a short header only with the QUIC bit clear.
	if s.nonQUIC != nil && data[0]&0x40 == 0 {
		return false
	}
	return true
}

// rememberFlow records p's flow after the generic chain routed it to c and c
// authenticated it, when the fast path could serve its successors.
func (s *UDPServer) rememberFlow(c *Conn, p *receivedUDP) {
	e, data := s.endpoint, p.data
	r := e.router
	n := r.cidLength
	if c == nil || c.closed || n <= 0 || n > 20 || len(data) < 1+n || data[0]&0x80 != 0 || e.networks == nil || len(r.foreignIDs) != 0 || len(r.forwardRegistrations) != 0 {
		s.flow = flowEntry{}
		return
	}
	// Receiving can change the routing it was routed by: a retirement applied
	// at path activation can unregister this very CID. Remember the flow only
	// if its CID still routes to c now.
	if r.lookupID(data[1:1+n]) != c {
		s.flow = flowEntry{}
		return
	}
	f := flowEntry{conn: c, local: p.local, peer: p.peer, n: n, idsVersion: r.idsVersion, socketsVersion: e.socketsVersion, locals: len(e.locals), v6Only: len(e.v6Only)}
	copy(f.dcid[:], data[1:1+n])
	s.flow = f
}

// forgetFlow drops the remembered flow if it is c's: a removed connection
// stays reachable through nothing.
func (s *UDPServer) forgetFlow(c *Conn) {
	if s.flow.conn == c {
		s.flow = flowEntry{}
	}
}
