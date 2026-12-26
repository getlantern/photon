package transport

import (
	"errors"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

const defaultPathMTUCeiling = 1452

// startPathMTUSearch initializes discovery for a single validated path.
// Ceiling is a UDP payload size constrained by the peer's limit.
func (c *Conn) startPathMTUSearch(id uint64, ceiling int) error {
	if err := c.check(); err != nil {
		return err
	}
	if c.multipath == nil || !c.confirmed || c.peerParams == nil {
		return ErrHandshakeUnconfirmed
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return errNoPathForControl
	}
	app := state.application
	if app.mtu != nil {
		return errors.New("quic: MTU search already initialized")
	}
	if id != 0 && app.validation.state != PathValidated {
		return errors.New("quic: MTU search requires validated path")
	}
	if ceiling < minimumQUICMTU || uint64(ceiling) > c.peerParams.MaxUDPPayloadSize {
		return errors.New("quic: MTU search exceeds peer UDP limit")
	}
	search, err := newMTUSearch(ceiling)
	if err != nil {
		return err
	}
	app.mtu = &search
	c.multipath.seedMTU(app)
	return nil
}

// packetPayloadLimit uses the configured original-path size or authenticated
// probe confirmation.
// Larger ordinary writes reserve split metadata for portable fallback.
func (a *pathApplication) packetPayloadLimit() int {
	if a.mtu != nil {
		return max(minimumQUICMTU, a.mtu.confirmed)
	}
	return minimumQUICMTU
}

// streamPayloadLimit is how much STREAM data at offset of stream id a write
// queues in one frame for path. A plain upload or download fills its packets.
// Otherwise the largest headers a packet could need are allowed for:
//   - with several paths, so a frame fits any of the same size;
//   - at the minimum size, where a larger frame would have to reserve send
//     buffer for its splitting (streamSplitReservation);
//   - while the peer sends too, so an ACK can ride along (bundlePathACK):
//     alone, ACKs would be later, and the peer's sending would grow more
//     slowly.
func (c *Conn) streamPayloadLimit(path, id, offset uint64) int {
	state := c.multipath.path(path)
	app := state.application
	if _, only := c.multipath.only(); only && app.packetPayloadLimit() > minimumQUICMTU && !c.peerSending() {
		return app.streamRoom(state.sendingCIDLen(), id, offset)
	}
	limit := app.packetPayloadLimit() - (minimumQUICMTU - portableStreamPayload)
	if limit >= 1<<14 {
		limit -= 2
	} // STREAM length grows from two to four bytes.
	return limit
}

// sendingPackets is how many packets of STREAM or DATAGRAM data within a round
// trip count as the peer sending: as many as make an ACK due. A request in one
// packet doesn't count, and its response is a plain download.
const sendingPackets = ackElicitingThreshold

// notePeerData counts a packet with STREAM or DATAGRAM data from the peer.
func (c *Conn) notePeerData() {
	state, only := c.multipath.only()
	if !only || state.application == nil {
		return
	}
	s, next := &c.streams, state.application.space.nextPN
	if c.roundTripSince(s.peerRoundPN) {
		s.peerRoundPackets, s.peerRoundPN = 0, next
	}
	s.peerRoundPackets++
	if s.peerRoundPackets >= sendingPackets {
		s.peerSent, s.peerSentPN = true, next
	}
}

// ackCannotRide reports whether an ACK owed to a sending peer has no room beside
// the next queued data, which was sized before the peer started to send. Such
// an ACK goes out first, rather than wait for its deadline behind the backlog,
// but only when the data could leave now, as the ACK would have with it: ACKs
// aren't congestion controlled, and would otherwise answer every packet.
func (c *Conn) ackCannotRide(app *pathApplication, cidLen int, now time.Time) bool {
	if app.space.unackedEliciting == 0 {
		return false
	}
	if _, only := c.multipath.only(); !only || !c.peerSending() {
		return false
	}
	if app.mtuNeedsValidation && app.validation.state != PathValidated {
		return false // the data waits for the path to be validated again
	}
	f, ok := app.space.queue[0].frame.(wire.StreamFrame)
	if !ok {
		return false
	}
	// A frame too large for the path, after its size dropped, is split into
	// ones that leave the ACK room.
	room := app.streamRoom(cidLen, f.StreamID, f.Offset)
	if len(f.Data) > room || len(f.Data)+minACKSize <= room {
		return false
	}
	size := app.packetPayloadLimit()
	return app.budget.CanSend(size) && app.sent.CanRecord(recovery.Application, true) && app.sent.Outstanding(recovery.Application) < maxSentPackets &&
		app.congestion.CanSend(app.sent.BytesInFlight, size, true, false) &&
		app.pacer.DelayFor(now, app.congestion, app.sent.RTT.Smoothed, size) <= 0
}

// carriesData reports whether the packet has STREAM or DATAGRAM frames.
func (p *pathPacket) carriesData() bool {
	if len(p.streams) != 0 {
		return true
	}
	for _, f := range p.frames {
		switch f.(type) {
		case wire.StreamFrame, wire.DatagramFrame:
			return true
		}
	}
	return false
}

// peerSending reports whether the peer has been sending within about a round
// trip. Path zero must be the only one.
func (c *Conn) peerSending() bool {
	return c.streams.peerSent && !c.roundTripSince(c.streams.peerSentPN)
}

// roundTripSince reports whether the peer has acknowledged packet pn of path
// zero, the next to be sent at some moment, or a later one: at least a round
// trip has passed since then.
func (c *Conn) roundTripSince(pn uint64) bool {
	largest, ok := c.multipath.zero.application.sent.LargestAcked(recovery.Application)
	return ok && largest >= pn
}

// streamRoom is the most STREAM data at offset of stream id that fits a packet
// to a peer CID of cidLen bytes, alone. If the CID is longer by the time it is
// sent, or the path smaller, the frame is split (splitQueuedStream).
func (a *pathApplication) streamRoom(cidLen int, id, offset uint64) int {
	limit := a.packetPayloadLimit() - (1 + cidLen + 4 + 16) - (1 + wire.VarintLen(id))
	if offset != 0 {
		limit -= wire.VarintLen(offset)
	}
	return limit - wire.VarintLen(uint64(limit))
}

func (a *pathApplication) streamFits(cidLen int, f wire.StreamFrame) bool {
	return len(f.Data) <= a.streamRoom(cidLen, f.StreamID, f.Offset)
}

// sendingCIDLen is the length of the CID the path's packets now carry, or
// the longest there is if it has none.
func (s *pathCIDState) sendingCIDLen() int {
	if _, peer := s.sendingID(); len(peer.cid) != 0 {
		return len(peer.cid)
	}
	return 20
}

// Start lazily at output selection, including paths validated after handshake.
// 1452 fits the usual 1500-byte IPv6 link without assuming that it is reachable;
// every increase still requires an authenticated probe acknowledgment.
func (c *Conn) startRuntimeMTUSearches() error {
	if !c.config.enablePathMTUDiscovery || c.config.DisablePathMTUDiscovery || !c.confirmed || c.multipath == nil || c.peerParams == nil || c.Closing() || c.Draining() {
		return nil
	}
	ceiling := int(min(uint64(defaultPathMTUCeiling), c.peerParams.MaxUDPPayloadSize))
	if ceiling <= minimumQUICMTU {
		return nil
	}
	for id, state := range c.multipath.all() {
		a := state.application
		if a == nil || a.network == nil || a.mtu != nil || c.multipath.abandonment(id) != nil || (id != 0 && a.validation.state != PathValidated) {
			continue
		}
		if err := c.startPathMTUSearch(id, ceiling); err != nil {
			return err
		}
	}
	return nil
}

// seedInitialPathMTU carries the administrator's initial size onto the original
// confirmed path. It is not discovery evidence for any other network tuple.
// Keeping a search object even when discovery is disabled lets EMSGSIZE and
// black-hole handling reuse the ordinary split/retransmission fallback.
func (c *Conn) seedInitialPathMTU(app *pathApplication) {
	size := c.basePacketPayloadLimit()
	if size <= minimumQUICMTU && c.basePacketLimit == 0 {
		return
	}
	ceiling := int(min(c.peerParams.MaxUDPPayloadSize, uint64(defaultPathMTUCeiling)))
	search, _ := newMTUSearch(ceiling)
	search.confirmed = size
	search.fixed = c.config.DisablePathMTUDiscovery || !c.config.enablePathMTUDiscovery
	if c.basePacketLimit != 0 {
		search.upper = size
	}
	app.mtu = &search
	if c.basePacketLimit != 0 {
		app.updateMTURaise(c.baseMTUFallbackAt)
	}
}

// basePacketPayloadLimit covers the original tuple before address-aware path
// adoption, including runtimes bound to a wildcard local address.
func (c *Conn) basePacketPayloadLimit() int {
	limit := max(minimumQUICMTU, int(c.config.InitialPacketSize))
	if c.basePacketLimit != 0 {
		limit = min(limit, c.basePacketLimit)
	}
	if c.peerParams != nil {
		limit = min(limit, int(min(c.peerParams.MaxUDPPayloadSize, uint64(defaultPathMTUCeiling))))
	}
	return limit
}
