package transport

import (
	"encoding/binary"
	"errors"
	"github.com/getlantern/photon/internal/packet"
	"net/netip"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// sealMultipathClose consumes one packet number on a surviving path. Closing
// retransmissions reuse the cached ciphertext, never repeat an AEAD operation.
func (c *Conn) sealMultipathClose(frame wire.ConnectionCloseFrame) (uint64, []byte, error) {
	id, ok := c.survivingPath(^uint64(0))
	if !ok {
		return 0, nil, &TransportError{Code: 0x10, Reason: "no viable path for connection close"}
	}
	packet, err := c.sealCloseOnPath(id, frame)
	return id, packet, err
}

// sealCloseOnPath seals frame on path id with the CID it sends with.
func (c *Conn) sealCloseOnPath(id uint64, frame wire.ConnectionCloseFrame) ([]byte, error) {
	app := c.multipath.path(id).application
	if err := c.prepareApplicationKeys(); err != nil {
		return nil, err
	}
	keys := c.writeKeys(applicationSpace)
	if keys == nil {
		return nil, ErrHandshakeUnconfirmed
	}
	limit, _ := keys.UsageLimits()
	if c.sealed[applicationSpace] >= limit {
		return nil, c.fail(aeadLimitError())
	}
	pn := app.space.nextPN
	if pn >= wire.MaxVarint {
		return nil, c.exhaustPacketNumbers()
	}
	payload, err := frame.Append(nil)
	if err != nil {
		return nil, err
	}
	state := c.multipath.path(id)
	sequence, peer := state.sendingID()
	if len(peer.cid) == 0 {
		// Sending hasn't settled after the peer retired the CID it used
		// (usable): a zero-length DCID couldn't be routed.
		return nil, &TransportError{Code: 0x10, Reason: "no viable path for connection close"}
	}
	first := c.greaseQUICBit(0x43)
	if c.applicationKeys.phase {
		first |= 4
	}
	header := append([]byte{first}, peer.cid...)
	header = binary.BigEndian.AppendUint32(header, uint32(pn))
	b, err := keys.SealPath(header, payload, pn, uint32(id))
	if err != nil {
		return nil, c.fail(err)
	}
	c.sealed[applicationSpace]++
	app.space.nextPN++
	peer.used = true
	state.peer.setActive(sequence, peer)
	return b, nil
}

// receiveClosingMultipath only authenticates bound paths and recognizes a
// peer close. It never dispatches stream/control work or accepts new paths.
func (c *Conn) receiveClosingMultipath(raw []byte, local, remote netip.AddrPort, now time.Time) error {
	if !now.Before(c.closing.until) {
		c.Close()
		return c.err
	}
	if c.multipath == nil || len(raw) == 0 || uint64(len(raw)) > c.config.Parameters.MaxUDPPayloadSize {
		return c.err
	}
	tuple, err := canonicalPathTuple(local, remote)
	if err != nil {
		return c.err
	}
	h, err := c.parseHeader(raw)
	if err != nil || h.Long || h.Type != wire.OneRTT {
		return c.err
	}
	id, ok := c.multipath.lookupLocal(h.DCID)
	if !ok {
		return c.err
	}
	app := c.multipath.path(id).application
	if app == nil || app.network == nil || app.space.received == nil {
		return c.err
	}
	// The path may send to an address the peer never validated, named by a
	// copied packet: the peer may still be at the validated one, and is
	// answered there too.
	s := c.closing
	validated := s.validated != nil && id == s.pathID && tuple == *s.validated
	if *app.network != tuple && !validated {
		return c.err
	}
	keys := c.readKeys(applicationSpace)
	if keys == nil {
		return c.err
	}
	if err := c.checkIntegrityLimit(keys); err != nil {
		c.Close()
		return c.err
	}
	_, plain, pn, err := c.openApplicationPath(uint32(id), raw, h.PNOffset, app.space.received.Expected(), now)
	if err != nil {
		if authenticatedOpenError(err) {
			c.authenticatedPackets++
		}
		if errors.Is(err, packet.ErrAuthentication) {
			c.failedAuth++
			if c.failedAuth >= c.integrityLimit {
				c.Close()
				return c.err
			}
		}
		return c.err
	}
	c.authenticatedPackets++
	// Credit belongs to the arriving path, even if the cached close uses another.
	if validated {
		s.validatedBudget.Received(len(raw))
		s.validatedCredit.Received(len(raw))
	} else {
		app.budget.Received(len(raw))
		s.responseCredit.Received(len(raw))
	}
	app.space.received.Record(pn, now)
	frames, _, err := parsePacketFrames(plain, wire.FrameContext{PacketType: wire.OneRTT, SenderIsServer: !c.config.Server, ResetStreamAtEnabled: c.config.Parameters.ResetStreamAt, MaxDatagramFrameSize: c.config.Parameters.MaxDatagramFrameSize, MultipathNegotiated: !c.multipath.baseOnly})
	if err == nil {
		for _, f := range frames {
			if _, ok := f.(wire.ConnectionCloseFrame); ok {
				return c.beginDraining(ErrPeerClosed, now)
			}
		}
	}
	if validated {
		s.validatedHeard = true
		s.answerValidated = s.answerValidated || !now.Before(s.validatedNext)
		return c.err
	}
	if !now.Before(c.closing.nextResponse) {
		c.closing.pending = true
	}
	return c.err
}
