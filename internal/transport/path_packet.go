package transport

import (
	"errors"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

type pathPacket struct {
	pathID         uint64
	destinationCID []byte
	number         uint64
	frames         []wire.Frame
	// streams holds a packet's frames when all are STREAM frames (padding
	// aside), unboxed (appendPacketFramesSplit); frames is then empty. Only
	// decodeMultipathPacketFrom given a parsed header, as
	// handleBoundMultipathData calls it, fills it.
	streams []wire.StreamFrame
	receipt Receipt
}

// nonProbing reports whether the packet has a non-probing frame (RFC 9000
// §9.1): any STREAM frame is one.
func (p *pathPacket) nonProbing() bool {
	return len(p.streams) != 0 || hasNonProbing(p.frames)
}

// maxKeptStreamFrames bounds the STREAM frames' buffer a connection keeps
// between packets (receivedPathStorage.streams).
const maxKeptStreamFrames = 16

type receivedPathStorage struct {
	packet  authenticatedPathPacket
	frames  []wire.Frame
	streams []wire.StreamFrame
	cid     []byte
	plain   []byte
}

// release clears the plaintext and the last packet's frames, which refer to
// it, and drops the storage.
func (r *receivedPathStorage) release() {
	clear(r.plain[:cap(r.plain)])
	clear(r.frames[:cap(r.frames)])
	clear(r.streams[:cap(r.streams)])
	*r = receivedPathStorage{}
}

// authenticatedPathPacket retains frame evidence before address admission.
// Authentication may update key-phase, integrity and idle state, but this stage
// does not record receipt, queue ACKs, dispatch frames or grant address credit.
type authenticatedPathPacket struct {
	marking      ECN
	packet       pathPacket
	ackEliciting bool
}

// decodeMultipathPacket is the ordinary admitted-path receive operation.
func (c *Conn) decodeMultipathPacket(raw []byte, now time.Time) (*pathPacket, error) {
	return c.decodeMultipathPacketECN(raw, now, ECNUnknown)
}
func (c *Conn) decodeMultipathPacketECN(raw []byte, now time.Time, marking ECN) (*pathPacket, error) {
	return c.decodeMultipathPacketFrom(raw, nil, 0, now, marking)
}

// decodeMultipathPacketFrom is decodeMultipathPacketECN for a caller that
// has already parsed raw's header into h and found its path id, and checked
// what authenticateMultipathPacketInto checks before parsing; a nil h parses.
func (c *Conn) decodeMultipathPacketFrom(raw []byte, h *wire.Header, id uint64, now time.Time, marking ECN) (*pathPacket, error) {
	// Nothing on this path keeps the packet, its plaintext, its frames or its
	// CID past the caller's dispatch, which copies any data it keeps as the
	// base path's does (decodeScratch), so they live in the connection's
	// receive storage.
	// Only the last packet's frames: a parse failing partway may leave more
	// in the array, but it fails the connection, whose teardown clears it all
	// (receivedPathStorage.release).
	clear(c.received.frames)
	clear(c.received.streams)
	c.received.streams = c.received.streams[:0]
	c.received.packet = authenticatedPathPacket{}
	if cap(c.received.plain) < len(raw) {
		c.received.plain = make([]byte, len(raw))
	}
	var ok bool
	var err error
	if h == nil {
		ok, err = c.authenticateMultipathPacketInto(raw, now, marking, &c.received.packet, c.received.plain[:len(raw)], c.received.frames[:0], c.received.cid[:0])
	} else {
		ok, err = c.authenticateParsedPathPacketInto(raw, h, id, now, marking, &c.received.packet, c.received.plain[:len(raw)], c.received.frames[:0], c.received.cid[:0], &c.received.streams)
	}
	if err != nil || !ok {
		return nil, err
	}
	authenticated := &c.received.packet
	if authenticated.packet.frames != nil {
		c.received.frames = authenticated.packet.frames
	}
	c.received.cid = authenticated.packet.destinationCID
	// A peer can pack hundreds of empty STREAM frames into one packet: this
	// packet keeps the room it took, which its caller drops after dispatch
	// (releaseStreams), and the storage keeps none of it.
	if cap(c.received.streams) > maxKeptStreamFrames {
		c.received.streams = nil
	}
	decoded, err := c.recordMultipathPacketInto(authenticated, now, &authenticated.packet)
	if decoded == nil {
		// Nothing dispatches it, and the caller releases nothing.
		authenticated.packet.releaseStreams()
	}
	return decoded, err
}

// releaseStreams drops a dispatched packet's STREAM frames if they took more
// room than the connection keeps between packets (maxKeptStreamFrames).
func (p *pathPacket) releaseStreams() {
	if cap(p.streams) > maxKeptStreamFrames {
		p.streams = nil
	}
}

// authenticateMultipathPacket permits address selection to inspect authenticated
// frame evidence before committing receive history. A nil result means discard.
func (c *Conn) authenticateMultipathPacket(raw []byte, now time.Time) (*authenticatedPathPacket, error) {
	return c.authenticateMultipathPacketECN(raw, now, ECNUnknown)
}
func (c *Conn) authenticateMultipathPacketECN(raw []byte, now time.Time, marking ECN) (*authenticatedPathPacket, error) {
	authenticated := new(authenticatedPathPacket)
	ok, err := c.authenticateMultipathPacketInto(raw, now, marking, authenticated, nil, nil, nil)
	if err != nil || !ok {
		return nil, err
	}
	return authenticated, nil
}

// authenticateMultipathPacketInto fills out, decrypting into plain, parsing
// frames into frames and copying the destination CID into cid. Each may be a
// lent buffer, or nil for a result that is kept.
func (c *Conn) authenticateMultipathPacketInto(raw []byte, now time.Time, marking ECN, out *authenticatedPathPacket, plain []byte, frames []wire.Frame, cid []byte) (bool, error) {
	if marking > ECNCE && marking != ECNUnknown {
		return false, errors.New("quic: invalid ECN codepoint")
	}

	if err := c.check(); err != nil {
		return false, err
	}
	if c.multipath == nil || !c.confirmed || len(raw) == 0 || uint64(len(raw)) > c.config.Parameters.MaxUDPPayloadSize {
		return false, nil
	}
	h, err := c.parseHeader(raw)
	if err != nil || h.Type != wire.OneRTT || h.Long {
		return false, nil
	}
	id, ok := c.multipath.lookupLocal(h.DCID)
	if !ok {
		return false, nil
	}
	return c.authenticateParsedPathPacketInto(raw, &h, id, now, marking, out, plain, frames, cid, nil)
}

// authenticateParsedPathPacketInto is authenticateMultipathPacketInto after
// its checks, its header parse and its path lookup: h is raw's 1-RTT header,
// whose destination CID names path id. A non-nil streams lends a buffer for a
// STREAM-only packet's frames (appendPacketFramesSplit).
func (c *Conn) authenticateParsedPathPacketInto(raw []byte, h *wire.Header, id uint64, now time.Time, marking ECN, out *authenticatedPathPacket, plain []byte, frames []wire.Frame, cid []byte, streams *[]wire.StreamFrame) (bool, error) {
	state := c.multipath.path(id)
	if state.application == nil {
		return false, nil
	}
	app := state.application
	keys := c.readKeys(applicationSpace)
	if keys == nil {
		return false, nil
	}
	if err := c.checkIntegrityLimit(keys); err != nil {
		return false, err
	}
	_, plain, pn, err := c.openApplicationPathInto(plain, uint32(id), raw, h.PNOffset, max(app.space.authenticatedExpected, app.space.received.Expected()), now)
	if err != nil {
		return false, c.packetOpenFailure(err)
	}
	app.space.authenticatedExpected = max(app.space.authenticatedExpected, pn+1)
	c.authenticatedPackets++
	c.receivedIdleActivity(now)
	c.heardOnPath(id, app, now)
	frames, split, eliciting, err := appendPacketFramesSplit(frames, streams, plain, wire.FrameContext{PacketType: wire.OneRTT, SenderIsServer: !c.config.Server, ResetStreamAtEnabled: c.config.Parameters.ResetStreamAt, MaxDatagramFrameSize: c.config.Parameters.MaxDatagramFrameSize, MultipathNegotiated: !c.multipath.baseOnly})
	if err != nil {
		return false, c.fail(err)
	}
	*out = authenticatedPathPacket{marking: marking,
		packet:       pathPacket{destinationCID: append(cid, h.DCID...), pathID: id, number: pn, frames: frames},
		ackEliciting: eliciting,
	}
	if split != nil {
		out.packet.streams = *split
	}
	return true, nil
}

// recordMultipathPacket records an authenticated packet: one on an established
// tuple, or on a nominated migration candidate (migration_receive.go). Copy
// metadata so admission does not erase evidence in the authentication result.
func (c *Conn) recordMultipathPacket(authenticated *authenticatedPathPacket, now time.Time) (*pathPacket, error) {
	return c.recordMultipathPacketInto(authenticated, now, new(pathPacket))
}

// recordMultipathPacketInto records into out, which may be the authentication
// result's own packet when nothing else reads that result.
func (c *Conn) recordMultipathPacketInto(authenticated *authenticatedPathPacket, now time.Time, out *pathPacket) (*pathPacket, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	if authenticated == nil || c.multipath == nil {
		return nil, errPathBinding
	}
	decoded := authenticated.packet
	state := c.multipath.path(decoded.pathID)
	if state == nil || state.application == nil {
		return nil, errPathBinding
	}
	app := state.application
	previous, hadPrevious := app.space.received.Largest()
	receipt, err := app.space.received.RecordECN(decoded.number, now, authenticated.marking)
	if err != nil {
		return nil, c.fail(err)
	}
	if receipt == ForgottenPacket {
		return nil, nil
	}
	if authenticated.ackEliciting {
		c.endBurstIfUrgent(app.space.scheduleACK(applicationSpace, decoded.number, previous, hadPrevious, authenticated.marking, now, c.ackDelay(), minimumRTT(app.sent)))
	}
	decoded.receipt = receipt
	if receipt != NewPacket {
		decoded.frames, decoded.streams = nil, nil
	}
	*out = decoded
	return out, nil
}
