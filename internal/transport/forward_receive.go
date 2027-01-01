package transport

import (
	"errors"
	"time"
)

// handleForwardedDatagram authorizes only the connection bound to the source
// registration. A foreign socket never becomes a listener socket or a globally
// accepted local address. The normal engine still authenticates and validates
// the tuple before applying frames. Unroutable reset candidates can arrive via
// token hints; live tuple/token checks and authentication remain on this owner.
// The result suppresses further reset selection after authentication or reset receipt.
// Other unknown traffic has no admission or raw-delivery fallback on this path.
func (e *ServerEndpoint) handleForwardedDatagram(p receivedUDP, now time.Time) bool {
	_, progressed := e.handleForwardedDatagramConn(p, now)
	return progressed
}

// handleForwardedDatagramConn is handleForwardedDatagram also reporting the
// one connection the datagram was checked against, nil if none.
func (e *ServerEndpoint) handleForwardedDatagramConn(p receivedUDP, now time.Time) (*Conn, bool) {
	h := e.router.handoff
	if e.closed || h == nil || p.route == nil || !p.forwarded || p.err != nil || (p.marking > ECNCE && p.marking != ECNUnknown) {
		return nil, false
	}
	if len(p.data) == 0 {
		return nil, false
	}
	tuple, err := canonicalPathTuple(p.local, p.peer)
	if err != nil || tuple.local.Addr().IsUnspecified() {
		return nil, false
	}
	route := p.route
	if route.target != h || route.local != tuple.local || route.revoked.Load() {
		return nil, false
	}
	h.mu.Lock()
	c := h.routes[route]
	closed := h.closed
	h.mu.Unlock()
	if closed || c == nil {
		return nil, false
	}
	owner := e.networks[c]
	if owner == nil || c.closed || !c.confirmed || c.multipath == nil {
		return nil, false
	}
	if p.resetFallback {
		// The source has already failed normal CID authentication. Its hint can
		// select this registration, but only live owner state authorizes receipt.
		if !c.resetTupleKnown(tuple, now) || !c.isStatelessReset(p.data) {
			return nil, false
		}
	} else {
		selected, known := e.router.RouteNetwork(p.data, tuple.local, tuple.remote)
		if !known || selected != c {
			return nil, false
		}
	}
	before := c.authenticatedPackets
	receiveErr := owner.receiveECN(p.data, tuple.local, tuple.remote, now, p.marking)
	if c.authenticatedPackets == before {
		e.rejected(c)
	}
	_ = e.syncAt(c, now)
	return c, c.authenticatedPackets != before || errors.Is(receiveErr, ErrStatelessReset)
}
