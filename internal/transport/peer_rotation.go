package transport

import (
	"errors"
	"math/rand/v2"
)

// Automatic peer CID rotation, as quic-go's connIDManager does: once as soon
// as the handshake is confirmed and the peer has given a spare CID, so the
// connection stops using the CID its handshake exposed, then every 5,000 to
// 15,000 packets, when two of the peer's CIDs are spare, so a migration
// probe still has one after. Only the primary path's CIDs rotate; RFC 9000
// §5.1.2 lets an endpoint change to another available CID at any time.
//
// Rotation waits while the peer is migrating on the primary path, whose
// candidates, responders and probes rely on the path's current CID. A local
// migration (Conn.Migrate, an AddPath handle) doesn't hold it back: its
// candidate's CID is reserved, and rotation keeps reserved CIDs (rotate).
const (
	peerRotationPackets = 10000
	// peerRotationRetry is how many packets pass before a rotation that
	// found no spare CID, a migration under way or a full send queue tries
	// again: the check stays out of the per-packet path.
	peerRotationRetry = 64
)

// maybeRotatePeerID rotates the primary path's peer CID if one is due. The
// due check is inlined into every packet build; the rest isn't.
func (c *Conn) maybeRotatePeerID() {
	if c.config.RotatePeerIDs && c.sentTotals.packets >= c.peerRotationAt {
		c.rotatePeerIDIfReady()
	}
}

// rotatePeerIDIfReady rotates, or schedules the next try. Its failures are
// retried later, never the connection's.
func (c *Conn) rotatePeerIDIfReady() {
	if !c.confirmed || c.peerIDs == nil || c.Closing() || c.Draining() || c.closed {
		return
	}
	current, ok := c.peerIDs.active[c.peerIDs.current]
	if !ok || len(current.cid) == 0 || (c.multipath != nil && c.multipath.abandonment(0) != nil) {
		c.peerRotationAt = ^uint64(0) // zero-length CIDs, or no primary path: never
		return
	}
	first := c.peerIDs.current == 0
	need := 2
	if first {
		need = 1
	}
	if c.peerIDs.spare() < need || c.migratingPrimary() || c.ownerPending {
		if first {
			// Until the handshake's CID is gone, try on every packet: a
			// peer such as quic-go may send its CIDs only after
			// confirmation, and a short connection may never send 64
			// more packets.
			c.peerRotationAt = c.sentTotals.packets
		} else {
			c.peerRotationAt = c.sentTotals.packets + peerRotationRetry
		}
		return
	}
	if err := c.RotatePeerID(); err != nil {
		if !errors.Is(err, ErrSendBuffer) && c.check() != nil {
			return
		}
		c.peerRotationAt = c.sentTotals.packets + peerRotationRetry
		return
	}
	c.peerRotationAt = c.sentTotals.packets + peerRotationPackets/2 + rand.Uint64N(peerRotationPackets)
}

// spare counts the peer CIDs a rotation or migration could take: unused,
// unreserved, after the current one.
func (p *peerIDs) spare() int {
	n := 0
	for seq, id := range p.active {
		if seq > p.current && !id.used && id.reservation == nil {
			n++
		}
	}
	return n
}

// migratingPrimary reports a peer's migration under way on the primary path,
// whose candidates, responders and probes rely on the path's current CID:
// rotation waits. Local candidates hold reserved CIDs, which rotation keeps.
func (c *Conn) migratingPrimary() bool {
	if c.multipath == nil {
		return false
	}
	state := c.multipath.path(0)
	if state == nil || state.application == nil {
		return false
	}
	app := state.application
	return app.migration != nil && (app.migration.candidate != nil || app.migration.provisional != nil || app.migration.previous != nil || len(app.migration.responders) != 0)
}
