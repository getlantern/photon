package transport

import (
	"cmp"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// nextMultipathPacket services pending path responses before ordinary ACK/data
// selection. It prefers ACKs on their source path, but can send them on any
// surviving path with credit. Then a slower path's own probes and control
// frames (ownsUrgentOutput). Data goes to the fastest path with room, by
// smoothed RTT, within available/backup preference groups. A slower path
// carries data only while the faster ones are held by their congestion
// window or pacing, borrowing it from their queues (nextSharedPathData), so
// a slow or lossy path adds capacity without holding up the transfer.
func (c *Conn) nextMultipathPacket(now time.Time) (uint64, []byte, error) {
	if c.pendingWrite != nil && !c.Closing() && !c.Draining() && !c.closed {
		return 0, nil, nil
	}
	if err := c.check(); err != nil {
		return 0, nil, err
	}
	if c.multipath == nil || !c.confirmed {
		return 0, nil, ErrHandshakeUnconfirmed
	}
	if err := c.updateKeysBeforeLimit(now); err != nil {
		return 0, nil, c.fail(err)
	}
	p := c.multipath
	if p.baseOnly {
		// Base mode owns exactly path zero: no path sorting, backup selection or
		// cross-path queue search is needed. Packet construction retains all gates.
		state := p.path(0)
		if state == nil || state.application == nil || p.abandonment(0) != nil || len(state.peer.active[state.peer.current].cid) == 0 {
			return 0, nil, nil
		}
		packet, err := c.nextPacketOnPath(0, now)
		return 0, packet, err
	}
	// Negotiated path state is bounded at 64, including retained paths.
	var storage [64]uint64
	ids := storage[:0]
	for id, state := range p.all() {
		if state.application != nil {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	usable := func(id uint64) bool {
		state := p.path(id)
		return p.abandonment(id) == nil && len(state.peer.active[state.peer.current].cid) > 0
	}
	// Service pending responses on their receive path before unrelated ACKs.
	// Blocked responses retain all send gates and do not stop other paths.
	for _, id := range ids {
		if !usable(id) || !p.path(id).application.hasPathResponse() {
			continue
		}
		b, err := c.nextPacketOnPathMode(id, id, now, false)
		if err != nil {
			return 0, nil, err
		}
		if b != nil {
			return id, b, nil
		}
	}
	// Retained abandoned receive spaces remain eligible ACK sources.
	for _, source := range ids {
		p.path(source).application.space.expireACKDelay(now)
		if !p.path(source).application.space.ackPending {
			continue
		}
		if usable(source) {
			b, err := c.nextPacketOnPathACK(source, source, now)
			if err != nil {
				return 0, nil, err
			}
			if b != nil {
				return source, b, nil
			}
		}
		for _, dest := range ids {
			if dest == source || !usable(dest) {
				continue
			}
			b, err := c.nextPacketOnPathACK(dest, source, now)
			if err != nil {
				return 0, nil, err
			}
			if b != nil {
				return dest, b, nil
			}
		}
	}
	var orderStorage [64]uint64
	order := append(orderStorage[:0], ids...)
	slices.SortStableFunc(order, func(a, b uint64) int {
		return cmp.Compare(p.path(a).application.sent.RTT.Smoothed, p.path(b).application.sent.RTT.Smoothed)
	})
	// A slower path's own work, its recovery probes and control frames, goes
	// before faster paths' data, so that it doesn't wait while they stay
	// busy. Its STREAM and DATAGRAM data waits its turn below.
	for _, id := range order[1:] {
		if !usable(id) || !p.path(id).application.ownsUrgentOutput() {
			continue
		}
		b, err := c.nextPacketOnPathMode(id, id, now, false)
		if err != nil {
			return 0, nil, err
		}
		if b != nil {
			return id, b, nil
		}
	}
	for _, backup := range []bool{false, true} {
		for offset := 0; offset < len(ids); offset++ {
			id := order[offset]
			if !usable(id) || p.path(id).backup != backup {
				continue
			}
			b, err := c.nextPacketOnPathMode(id, id, now, false)
			if err == nil && b == nil {
				b, err = c.nextSharedPathData(id, ids, now)
			}
			if err != nil {
				return 0, nil, err
			}
			if b != nil {
				return id, b, nil
			}
		}
	}
	// Discovery is background traffic. Try ordinary output (including borrowing
	// on backup paths) everywhere before committing any larger padded probe.
	for _, backup := range []bool{false, true} {
		for offset := 0; offset < len(ids); offset++ {
			id := order[offset]
			if !usable(id) || p.path(id).backup != backup || p.path(id).application.mtu == nil {
				continue
			}
			b, err := c.nextPacketOnPathMode(id, id, now, true)
			if err != nil {
				return 0, nil, err
			}
			if b != nil {
				return id, b, nil
			}
		}
	}
	return 0, nil, nil
}

// ownsUrgentOutput reports whether the path has a recovery probe due or
// queued frames other than STREAM and DATAGRAM data.
func (a *pathApplication) ownsUrgentOutput() bool {
	if a.probePending {
		return true
	}
	for _, item := range a.space.queue {
		switch item.frame.(type) {
		case wire.StreamFrame, wire.DatagramFrame:
		default:
			if !item.acked {
				return true
			}
		}
	}
	return false
}
