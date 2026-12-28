package transport

import (
	"errors"
	"syscall"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

type outboundMTUProbe struct {
	idleBefore     idleActivity
	idleRevision   uint64
	pathID, number uint64
	app            *pathApplication
	size           int
	confirm        bool   // a black-hole confirmation probe, at the current size
	ack, ackSent   bool   // a bundled ACK, and the key-phase ackSent before it
	ackGeneration  uint64 // key generation the packet used
}

func (c *Conn) outboundMTUProbe(id uint64, size int) *outboundMTUProbe {
	if c.multipath == nil || c.Closing() {
		return nil
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil {
		return nil
	}
	app := state.application
	m := app.mtu
	if b := &app.mtuBlackhole; m != nil && b.probing && size == m.confirmed && app.space.nextPN == b.probe+1 {
		return &outboundMTUProbe{idleRevision: c.idleRevision, pathID: id, number: b.probe, app: app, size: size, confirm: true}
	}
	if m == nil || !m.pending || m.candidate != size || app.space.nextPN != m.lastNumber+1 {
		return nil
	}
	return &outboundMTUProbe{idleRevision: c.idleRevision, pathID: id, number: m.lastNumber, app: app, size: size}
}

// HandleWriteError consumes an atomic zero-byte failed write of a committed
// datagram. Asynchronous callers must retain the descriptor and prevent further
// packet construction until this result has been handled.
// Dedicated MTU probes rejected with EMSGSIZE narrow their search. Oversized
// STREAM packets fall back to baseline validation and smaller retransmissions.
// Oversized DATAGRAM packets are dropped and trigger the same baseline fallback.
// Other failures abandon the path if another is usable, and otherwise remove
// the connection, unless its network is gone (outlasts). On an address no path
// has validated they end only the move or probe there.
// Calls must be serialized with NextDatagram and receive processing.
func (e *ServerEndpoint) HandleWriteError(out *Outbound, err error, now time.Time) {
	if out == nil || err == nil {
		return
	}
	if out.Conn != nil {
		// A rejected write may take its packet back out of flight.
		defer out.Conn.refreshMetrics()
	}
	if p := out.previous; p != nil && out.Conn != nil {
		// The address the peer left may be gone: that ends the check, not
		// the connection (migration_previous.go).
		if m := p.app.migration; m != nil && m.previous == p.probe {
			m.previous = nil
		}
		return
	}
	if probe := out.mtu; probe != nil && probe.confirm && out.Conn != nil && errors.Is(err, syscall.EMSGSIZE) && len(out.Data) == probe.size {
		// The probe's size no longer fits locally. The descriptor, not the
		// suspicion, decides: an ACK for another large packet may have
		// cleared the suspicion while this write was in progress, and the
		// rejection is definitive either way. While that size is still in
		// use, fall back as an oversized ordinary packet does; if it no
		// longer is, the probe is simply withdrawn.
		app := probe.app
		if app.mtu != nil && app.sent.RejectMTUProbe(probe.number) {
			if b := &app.mtuBlackhole; b.probing && b.probe == probe.number {
				b.probing = false
			}
			if app.mtu.confirmed >= probe.size {
				out.Conn.multipath.forgetMTU(app)
				app.resetMTU()
				app.mtuNeedsValidation = true
				app.mtu.upper = minimumQUICMTU
				app.updateMTURaise(now)
			}
			out.Conn.restoreIdleActivity(probe.idleBefore, probe.idleRevision)
			out.Conn.armPathRecovery(probe.pathID, now)
			return
		}
	}
	if probe := out.mtu; probe != nil && !probe.confirm && out.Conn != nil && errors.Is(err, syscall.EMSGSIZE) && len(out.Data) == probe.size {
		app := probe.app
		m := app.mtu
		current := m != nil && m.pending && m.lastNumber == probe.number && m.candidate == probe.size
		// A Packet Too Big or a reset can withdraw the attempt while its
		// write is still in flight (a foreign socket completes later). The
		// rejection then only withdraws the probe, as for a confirmation
		// probe whose size is no longer in use.
		if m != nil && app.sent.RejectMTUProbe(probe.number) {
			if current {
				m.tooLarge(probe.number)
				out.Conn.multipath.forgetMTUFrom(app, probe.size)
				// A local rejection is certain and immediate, unlike a
				// loss: the next, smaller probe need not wait out the
				// spacing.
				app.mtuNextProbe = now
				app.updateMTURaise(now)
			}
			out.Conn.restoreIdleActivity(probe.idleBefore, probe.idleRevision)
			out.Conn.armPathRecovery(probe.pathID, now)
			return
		}
	}
	if packet := out.large; packet != nil && out.Conn != nil && errors.Is(err, syscall.EMSGSIZE) && len(out.Data) == packet.size {
		app := packet.app
		if app.mtu != nil && app.space.sent.get(packet.number) == packet.item && app.sent.RejectLargePacket(packet.number) {
			out.Conn.noteReinjectSurvivor(queueLostItems(app.space, app.space, []recovery.Packet{{Number: packet.number}}))
			app.space.sent.remove(packet.number)
			delete(app.space.untracked, packet.number)
			if packet.ack {
				out.Conn.restoreBundledACK(app.space, packet.ackSent, packet.ackGeneration)
			}
			out.Conn.multipath.forgetMTU(app)
			app.resetMTU()
			app.mtuNeedsValidation = true
			app.mtu.upper = minimumQUICMTU
			app.updateMTURaise(now)
			out.Conn.restoreIdleActivity(packet.idleBefore, packet.idleRevision)
			out.Conn.armPathRecovery(packet.pathID, now)
			return
		}
	}

	if packet := out.datagram; packet != nil && out.Conn != nil && errors.Is(err, syscall.EMSGSIZE) && len(out.Data) == packet.size {
		app := packet.app
		if app.mtu != nil && app.lastSentDatagram && app.space.nextPN == packet.number+1 && app.sent.RejectLargePacket(packet.number) {
			// Payload and queue accounting were already released at commitment.
			// DATAGRAM frames are never retransmitted after write rejection.
			if packet.ack {
				out.Conn.restoreBundledACK(app.space, packet.ackSent, packet.ackGeneration)
			}
			out.Conn.multipath.forgetMTU(app)
			app.resetMTU()
			app.mtuNeedsValidation = true
			app.mtu.upper = minimumQUICMTU
			app.updateMTURaise(now)
			out.Conn.restoreIdleActivity(packet.idleBefore, packet.idleRevision)
			out.Conn.armPathRecovery(packet.pathID, now)
			return
		}
	}

	if packet := out.baseLarge; packet != nil && out.Conn != nil && errors.Is(err, syscall.EMSGSIZE) && len(out.Data) == packet.size {
		c := out.Conn
		s := &c.spaces[applicationSpace]
		if c.multipath == nil && s.nextPN == packet.number+1 && (packet.item == nil || s.sent.get(packet.number) == packet.item) && c.recovery.RejectLargePacket(packet.number) {
			if packet.item != nil {
				c.queueLost(applicationSpace, []recovery.Packet{{Number: packet.number}})
				s.sent.remove(packet.number)
				delete(s.untracked, packet.number)
			}
			if packet.ack {
				c.restoreBundledACK(s, packet.ackSent, packet.ackGeneration)
			}
			c.basePacketLimit, c.baseMTUFallbackAt = minimumQUICMTU, now
			c.restoreIdleActivity(packet.idleBefore, packet.idleRevision)
			if !c.confirmed {
				// The handshake, still in progress at this size, shows whether
				// the path carries it, and a challenge can't be sent yet.
				c.armTimer(now)
				return
			}
			c.baseMTUNeedsValidation = true
			// An older explicit validation may have its challenge behind the
			// now-blocked application queue. Restart in the reserved slot.
			c.retirePathChallenges()
			c.validation = pathValidation{}
			if err := c.ValidatePath(); err != nil {
				e.Remove(c)
				return
			}
			c.armTimer(now)
			return
		}
	}

	if out.Conn == nil || e.failOverWrite(out, err, now) {
		return
	}
	if !out.Conn.outlasts(err) {
		e.Remove(out.Conn)
		return
	}
	if probe := out.mtu; probe != nil && probe.app.sent.RejectMTUProbe(probe.number) {
		// Counted as lost, it would narrow the search or confirm a black
		// hole, though it says nothing about the size. Another goes later,
		// but not at the usual pace, which would wake a phone with no network
		// many times a second.
		probe.app.withdrawMTUProbe(probe.number)
		probe.app.pauseMTUProbes(now)
		out.Conn.restoreIdleActivity(probe.idleBefore, probe.idleRevision)
		out.Conn.armPathRecovery(probe.pathID, now)
	}
}

// Only reliable STREAM data qualifies for automatic re-packetization.
type outboundLargeStream struct {
	outboundMTUProbe
	item *sendItem
}

// outboundLargeStream describes the last packet for a write rejection, in
// storage when given: a borrowed descriptor's, which lives as long as its
// Outbound (nextDatagramInto). Otherwise it allocates.
func (c *Conn) outboundLargeStream(id uint64, size int, storage *outboundLargeStream) *outboundLargeStream {
	if size <= minimumQUICMTU || c.multipath == nil || c.Closing() {
		return nil
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil {
		return nil
	}
	app := state.application
	if app.mtu == nil || app.space.nextPN == 0 {
		return nil
	}
	number := app.space.nextPN - 1
	item := app.space.sent.get(number)
	if item == nil {
		return nil
	}
	if _, ok := item.frame.(wire.StreamFrame); !ok {
		return nil
	}
	probe := c.lastPathACKProbe(id, number)
	probe.app, probe.size = app, size
	if storage == nil {
		storage = new(outboundLargeStream)
	}
	*storage = outboundLargeStream{outboundMTUProbe: probe, item: item}
	return storage
}

// outboundLargeDatagram is outboundLargeStream for a large DATAGRAM packet.
func (c *Conn) outboundLargeDatagram(id uint64, size int, storage *outboundMTUProbe) *outboundMTUProbe {
	if size <= minimumQUICMTU || c.multipath == nil || c.Closing() {
		return nil
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil {
		return nil
	}
	app := state.application
	if app.mtu == nil || !app.lastSentDatagram || app.space.nextPN == 0 {
		return nil
	}
	probe := c.lastPathACKProbe(id, app.space.nextPN-1)
	probe.app, probe.size = app, size
	if storage == nil {
		storage = new(outboundMTUProbe)
	}
	*storage = probe
	return storage
}

// lastPathACKProbe describes the last multipath packet for a write-rejection
// rollback, including the ACK it carried if it was sent on path id as number.
func (c *Conn) lastPathACKProbe(id, number uint64) outboundMTUProbe {
	probe := outboundMTUProbe{idleRevision: c.idleRevision, pathID: id, number: number}
	if last := c.lastPathACK; last.bundled && last.pathID == id && last.number == number {
		probe.ack, probe.ackSent, probe.ackGeneration = true, last.ackSent, last.generation
	}
	return probe
}

type outboundBaseLarge struct {
	idleBefore    idleActivity
	idleRevision  uint64
	number        uint64
	size          int
	item          *sendItem // nil for unreliable DATAGRAM
	ack, ackSent  bool      // a bundled ACK, and the key-phase ackSent before it
	ackGeneration uint64    // key generation the packet used
}

func (c *Conn) outboundBaseLarge(size int, storage *outboundBaseLarge) *outboundBaseLarge {
	if size <= minimumQUICMTU || c.multipath != nil || !c.complete || c.Closing() || !c.lastBaseApplication {
		return nil
	}
	s := &c.spaces[applicationSpace]
	if s.nextPN == 0 {
		return nil
	}
	number := s.nextPN - 1
	item := s.sent.get(number)
	if item != nil {
		if _, ok := item.frame.(wire.StreamFrame); !ok {
			return nil
		}
	} else if !c.lastBaseDatagram {
		return nil
	}
	if storage == nil {
		storage = new(outboundBaseLarge)
	}
	*storage = outboundBaseLarge{idleRevision: c.idleRevision, number: number, size: size, item: item, ack: c.lastBaseACK, ackSent: c.lastBaseACKSent, ackGeneration: c.lastBaseACKGeneration}
	return storage
}
