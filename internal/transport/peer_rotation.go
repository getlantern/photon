package transport

import (
	"errors"
	"math/rand/v2"
)

// Automatic peer CID rotation, as quic-go's connIDManager does: once just
// after the handshake is confirmed, so the connection stops using the CID
// its handshake exposed, then every 5,000 to 15,000 packets, while at least
// two of the peer's CIDs remain spare, so a migration probe still has one.
// Only the primary path's CIDs rotate; RFC 9000 §5.1.2 lets an endpoint
// change to another available CID at any time.
const (
	peerRotationPackets = 10000
	// peerRotationRetry is how many packets pass before a rotation that
	// found no spare CID, a migration under way or a full send queue tries
	// again: the check stays out of the per-packet path.
	peerRotationRetry = 64
)

// maybeRotatePeerID rotates the primary path's peer CID if one is due. Its
// failures are retried later, never the connection's.
func (c *Conn) maybeRotatePeerID() {
	if !c.config.RotatePeerIDs || !c.confirmed || c.peerIDs == nil || c.sentTotals.packets < c.peerRotationAt || c.Closing() || c.Draining() || c.closed {
		return
	}
	first := c.peerIDs.current == 0
	need := 2
	if first {
		need = 1
	}
	if c.peerIDs.spare() < need || c.migratingPrimary() {
		c.peerRotationAt = c.sentTotals.packets + peerRotationRetry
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

// migratingPrimary reports a migration under way on the primary path, whose
// candidates and probes rely on the path's current CID: rotation waits.
func (c *Conn) migratingPrimary() bool {
	if c.multipath == nil {
		return false
	}
	state := c.multipath.path(0)
	if state == nil || state.application == nil {
		return false
	}
	app := state.application
	return len(app.localMigrations) != 0 || (app.migration != nil && (app.migration.candidate != nil || app.migration.provisional != nil || app.migration.previous != nil || len(app.migration.responders) != 0))
}
