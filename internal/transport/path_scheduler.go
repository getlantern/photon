package transport

import (
	"slices"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// nextMultipathPacket services pending path responses before ordinary ACK/data
// selection. It prefers ACKs on their source path, but can send them on any
// surviving path with credit. Then every path's own probes, validation and
// control frames (urgentOutputFirst). Data goes to the fastest path with room, by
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
	return c.nextCheckedMultipathPacket(now)
}

// nextCheckedMultipathPacket is nextMultipathPacket after its checks, for a
// caller that made them in the same pass (nextBoundMultipathPacket).
func (c *Conn) nextCheckedMultipathPacket(now time.Time) (uint64, []byte, error) {
	p := c.multipath
	if p.baseOnly {
		// Base mode owns exactly path zero: no path sorting, backup selection or
		// cross-path queue search is needed. Packet construction retains all gates.
		state := p.path(0)
		if state == nil || state.application == nil || p.abandonment(0) != nil || !state.usable() {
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
		return p.abandonment(id) == nil && state.usable()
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
		return fasterRTT(&p.path(a).application.sent.RTT, &p.path(b).application.sent.RTT)
	})
	// Every path's own work, its recovery probes, path validation and control
	// frames, goes before any path's data, so that a slower or backup path's
	// doesn't wait while the others stay busy. STREAM and DATAGRAM data waits
	// its turn below.
	// The fastest path, unless it's a backup, needs no pass: the data pass
	// serves it first, and scanning its queue would cost every packet.
	for i, id := range order {
		if i == 0 && !p.path(id).backup {
			continue
		}
		if !usable(id) || !c.urgentOutputFirst(p.path(id).application) {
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
	// Nothing left to send anywhere: a faster path with room resends what a
	// slower one still has in flight.
	for _, id := range order {
		if !usable(id) || p.path(id).backup {
			continue
		}
		// An attempt starts by clearing the deadline; one the data pass set,
		// for data borrowed and held by the pacer, stays unless the attempt
		// sets an earlier one.
		app := p.path(id).application
		before := app.pacingAt
		b, err := c.nextReinjectedData(id, ids, now)
		if err != nil {
			return 0, nil, err
		}
		if b != nil {
			return id, b, nil
		}
		if !before.IsZero() && (app.pacingAt.IsZero() || before.Before(app.pacingAt)) {
			app.pacingAt = before
		}
	}
	// Data the pacer held on loan to a path, borrowed or reinjected, has
	// left that path's queue, so the discovery pass below, which starts by
	// clearing the deadline, can't set it again. Every usable path's deadline
	// was set afresh by the passes above; keep them for when discovery sends
	// nothing.
	type deadline struct {
		id uint64
		at time.Time
	}
	paced := make([]deadline, 0, 4)
	for _, id := range order {
		if !usable(id) {
			continue
		}
		if at := p.path(id).application.pacingAt; !at.IsZero() {
			paced = append(paced, deadline{id, at})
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
	for _, d := range paced {
		if app := p.path(d.id).application; app.pacingAt.IsZero() || d.at.Before(app.pacingAt) {
			app.pacingAt = d.at
		}
	}
	return 0, nil, nil
}

// urgentOutputFirst reports whether app has a recovery probe or path
// validation due, or a sendable queued frame other than STREAM and DATAGRAM
// data. A queued frame behind data is moved to the queue's head, keeping the
// order of the frames it passes, so that the next packet starts with it.
func (c *Conn) urgentOutputFirst(app *pathApplication) bool {
	if app.probePending || app.mtuChallenge != nil {
		return true // the packet builder selects these before queued data
	}
	if app.mtuNeedsValidation && app.validation.state != PathValidating && app.validation.state != PathValidationFailed {
		return true // the packet builder starts this validation
	}
	s := app.space
	for i, item := range s.queue {
		if item.acked || c.blocksCIDAdvertisement(item.frame) {
			continue
		}
		switch item.frame.(type) {
		case wire.StreamFrame, wire.DatagramFrame:
			continue
		}
		if i > 0 {
			copy(s.queue[1:i+1], s.queue[:i])
			s.queue[0] = item
			s.uniformTail = nil // reordered: choose afresh (prioritizeStreams)
		}
		return true
	}
	return false
}
