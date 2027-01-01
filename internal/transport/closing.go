package transport

import (
	"bytes"
	"errors"
	"time"

	"github.com/getlantern/photon/internal/packet"
	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

var ErrLocalClosed = errors.New("quic: connection closed locally")
var ErrHandshakeUnconfirmed = errors.New("quic: handshake not confirmed")

// errCloseTooLarge is a CONNECTION_CLOSE that fits no Initial beside its token.
var errCloseTooLarge = errors.New("quic: token leaves no room to close the connection")

type closingState struct {
	pathID              uint64
	network             *pathTuple
	budget              *Amplification
	responseCredit      Amplification
	sent                bool
	packets             [][]byte
	nextPacket          int
	until, nextResponse time.Time
	interval            time.Duration
	pending             bool
	// early: a packet came before nextResponse. The peer may not have got the
	// close, and may send nothing more before until, so it's repeated then.
	early bool
	// validated is the path's validated address, with its budget, while
	// network is one the peer moved to that isn't (closeToValidated).
	validated       *pathTuple
	validatedBudget Amplification
	validatedCredit Amplification // as responseCredit, for what validated sends
	// unsettled: the close falling back to validated found sent there may be
	// in the socket writer's queue still (closeToValidated).
	unsettled        bool
	validatedPackets [][]byte
	// answerValidated: the close hasn't gone to validated yet, or a packet
	// came from there since it last did, no sooner than validatedNext.
	answerValidated bool
	validatedNext   time.Time
	// validatedHeard: a packet came from validated since the close last went
	// there, however soon: if that close never left, it is owed another.
	validatedHeard bool
	// validatedBuilt counts the closes built for validated, and
	// validatedRefused those whose write failed: several can be queued, and
	// only failures are reported. Only the first, refused before there is
	// another, is retried at once; other refusals leave validatedNext be.
	validatedBuilt, validatedRefused int
}

// validatedSent reports whether a close to validated has left, or may yet.
func (s *closingState) validatedSent() bool { return s.validatedBuilt > s.validatedRefused }

// deadline is when the closing period ends, or before that, when a packet that
// came too soon to be answered is.
func (s *closingState) deadline() time.Time {
	at := s.until
	if s.early && !s.nextResponse.IsZero() && s.nextResponse.Before(at) {
		at = s.nextResponse
	}
	if s.validated != nil && s.validatedHeard && !s.answerValidated && !s.validatedNext.IsZero() && s.validatedNext.Before(at) {
		at = s.validatedNext
	}
	return at
}

// expire makes the answers due that waited for deadline. They then wait for
// room to send, not for a time, so that a blocked one can't keep waking the
// owner.
func (s *closingState) expire(now time.Time) {
	if s.early && !now.Before(s.nextResponse) {
		s.early, s.pending = false, true
	}
	if s.validatedHeard && !now.Before(s.validatedNext) {
		s.answerValidated = true
	}
}

// heard notes a packet that the close answers.
func (s *closingState) heard(now time.Time) {
	if now.Before(s.nextResponse) {
		s.early = true
	} else {
		s.pending = true
	}
}

func (c *Conn) Closing() bool { return c.closing != nil && !c.closed }

// CloseWithError initiates an application close. Before handshake confirmation,
// it sends at available protection levels, converting handshake-level copies
// to APPLICATION_ERROR without a reason.
// NextDatagram must still be serviced to send close responses until the deadline.
// Close remains immediate local disposal.
func (c *Conn) CloseWithError(code uint64, reason string, now time.Time) error {
	if c.Closing() {
		return nil
	}
	if err := c.check(); err != nil {
		return err
	}
	if code > wire.MaxVarint {
		return wire.ErrVarintRange
	}
	frame := wire.ConnectionCloseFrame{Application: true, ErrorCode: code, Reason: []byte(reason[:min(len(reason), 900)])}
	return c.startClosing(frame, now, &ApplicationError{ErrorCode: ApplicationErrorCode(code), ErrorMessage: reason, cause: ErrLocalClosed})
}

// CloseTransportError can encode a previously reported protocol failure while
// its packet keys remain available. The caller supplies the transport code and
// triggering frame. Before confirmation, send at every available protection
// level. Confirmed connections use only 1-RTT.
func (c *Conn) CloseTransportError(code, trigger uint64, reason string, now time.Time) error {
	if c.Closing() {
		return nil
	}
	if c.closed || c.Draining() || !c.started {
		return c.check()
	}
	if code > wire.MaxVarint || trigger > wire.MaxVarint {
		return wire.ErrVarintRange
	}
	return c.startClosing(wire.ConnectionCloseFrame{ErrorCode: code, TriggerFrame: trigger, Reason: []byte(reason[:min(len(reason), 900)])}, now, &ConnectionTransportError{ErrorCode: TransportErrorCode(code), FrameType: trigger, ErrorMessage: reason, cause: ErrLocalClosed})
}

// sealClosePacket consumes a fresh packet number exactly once. Retransmissions
// reuse the protected result rather than invoking AEAD with that nonce again.
func (c *Conn) sealClosePacket(frame wire.ConnectionCloseFrame, space int) ([]byte, error) {
	if frame.Application && space != applicationSpace {
		frame = wire.ConnectionCloseFrame{ErrorCode: 0xc}
	}
	payload, err := frame.Append(nil)
	if err != nil {
		return nil, err
	}
	keys := c.writeKeys(space)
	limit, _ := keys.UsageLimits()
	counter := &c.sealed[space]
	if space == applicationSpace && c.sendingEarly() {
		counter = &c.earlySealed
	}
	if *counter >= limit {
		return nil, c.fail(aeadLimitError())
	}
	pn := c.spaces[space].nextPN
	if pn >= wire.MaxVarint {
		return nil, c.exhaustPacketNumbers()
	}
	header, err := c.makeHeader(space, pn, len(payload)+16)
	if err == nil && space == initialSpace {
		// A long token may leave no room for the reason, or even for the type
		// of the frame at fault, where zero means unknown.
		limit := c.basePacketPayloadLimit()
		for _, shorter := range []wire.ConnectionCloseFrame{
			{ErrorCode: frame.ErrorCode, TriggerFrame: frame.TriggerFrame},
			{ErrorCode: frame.ErrorCode},
		} {
			if len(header)+len(payload)+16 <= limit {
				break
			}
			if payload, err = shorter.Append(nil); err != nil {
				return nil, err
			}
		}
		if len(header)+len(payload)+16 > limit {
			return nil, errCloseTooLarge
		}
		header, payload, err = c.padInitial(payload, pn, minimumQUICMTU)
	}
	if err != nil {
		return nil, err
	}
	packet, err := keys.Seal(header, payload, pn)
	if err != nil {
		return nil, c.fail(err)
	}
	*counter++
	c.spaces[space].nextPN++
	return packet, nil
}

func (c *Conn) startClosing(frame wire.ConnectionCloseFrame, now time.Time, cause error) error {
	if c.integrityLimit != 0 && c.failedAuth >= c.integrityLimit {
		return c.fail(aeadLimitError())
	}
	var packets [][]byte
	highest := initialSpace
	var closePath uint64
	var validatedPackets [][]byte
	var tooLarge error
	if c.multipath != nil && c.confirmed {
		id, packet, err := c.sealMultipathClose(frame)
		if err != nil {
			return err
		}
		closePath = id
		packets = append(packets, packet)
		highest = applicationSpace
		validatedPackets = c.validatedClosePackets(id, packets, frame)
	}
	for space := initialSpace; c.multipath == nil && space <= applicationSpace; space++ {
		if (c.confirmed && space != applicationSpace) || c.writeKeys(space) == nil {
			continue
		}
		packet, err := c.sealClosePacket(frame, space)
		if err == errCloseTooLarge {
			tooLarge = err
			continue // a Handshake packet carries no token
		}
		if err != nil {
			return err
		}
		packets = append(packets, packet)
		highest = space
	}
	if len(packets) == 0 {
		if tooLarge != nil {
			return c.fail(tooLarge)
		}
		return ErrHandshakeUnconfirmed
	}
	maxDelay := 25 * time.Millisecond
	if c.peerParams != nil {
		maxDelay = time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
	}
	pto := c.retentionPTO(highest == applicationSpace, maxDelay)
	c.closing = &closingState{packets: packets, until: now.Add(triple(pto)), interval: max(pto, time.Millisecond), pending: true}
	if c.pendingWrite != nil {
		c.pendingWrite.release()
	}
	c.closing.budget = &c.budget
	if c.multipath != nil {
		app := c.multipath.path(closePath).application
		c.closing.pathID, c.closing.network, c.closing.budget = closePath, app.network, app.budget
		if validatedPackets != nil {
			validated := app.migration.validated
			c.closing.validated, c.closing.validatedBudget, c.closing.validatedPackets = &validated, app.migration.validatedBudget, validatedPackets
			// The move may be a copied packet's, and the peer only reading:
			// it is told at once, not only once it sends.
			c.closing.answerValidated = true
		}
		for _, state := range c.multipath.all() {
			if app := state.application; app != nil {
				app.space.releaseQueue()
				app.space.sent, app.space.untracked = sentItems{}, nil
				app.space.clearACK()
				app.sent.Discard(recovery.Application)
				app.timer.DiscardKeys()
				*app.validation = pathValidation{}
				app.probePending = false
				app.migration = nil
				app.localMigrations = nil
				app.migrationResponse = nil
				app.pacingAt = time.Time{}
			}
		}
	}
	c.fail(cause)
	// The application reads completed streams directly, as after a peer
	// close: keep them, and release those it has read, before the streams go.
	c.retainCompletedReads()
	// No more stream or recovery work is useful. Retain keys only to recognize a
	// peer close and transition to draining, plus routing IDs until retirement.
	for i := range c.spaces {
		c.spaces[i].releaseQueue()
		c.spaces[i].sent, c.spaces[i].untracked = sentItems{}, nil
		c.spaces[i].clearACK()
		c.recovery.Discard(recovery.Space(i))
	}
	c.streams = streamSet{}
	c.validation = pathValidation{}
	c.datagrams = datagramBuffer{}
	c.pendingDatagrams = 0
	c.queuedBytes = 0
	// Nothing is left to send, so the send-buffer cache falls to its idle
	// bound now rather than holding the busy one through the closing period.
	c.trimSendBuffers()
	c.reservedResetBytes = 0
	c.deferred = nil
	c.deferredBytes = 0
	c.pendingMultipath = nil
	c.pendingMultipathBytes = 0
	c.timer.DiscardKeys()
	return nil
}

// validatedClosePackets returns the close for path id's validated address if
// the path sends to one that isn't, given packets sealed for that. It returns
// nil if there's none to send, which doesn't stop the connection closing.
func (c *Conn) validatedClosePackets(id uint64, packets [][]byte, frame wire.ConnectionCloseFrame) [][]byte {
	state := c.multipath.path(id)
	m := state.application.migration
	if m == nil || m.provisional == nil {
		return nil
	}
	if !m.provisional.freshCID {
		return packets
	}
	// The CID used at the new address isn't for the validated one (RFC 9000
	// §9.5). Another packet must be within the limits: reaching one would
	// fail the connection, which has its close.
	keys := c.writeKeys(applicationSpace)
	if keys == nil || len(state.peer.currentID().cid) == 0 || state.application.space.nextPN >= wire.MaxVarint {
		return nil
	}
	if limit, _ := keys.UsageLimits(); c.sealed[applicationSpace] >= limit {
		return nil
	}
	provisional := m.provisional
	m.provisional = nil
	packet, err := c.sealCloseOnPath(id, frame)
	m.provisional = provisional
	if err != nil {
		return nil
	}
	return [][]byte{packet}
}

// closeToValidated sends the close to the path's validated address after a
// write to tuple, an address the peer moved to but never validated, failed.
// If the write was to the validated address, the close goes on as it was.
// The write was the close itself, or data queued before it (isClose false),
// which says nothing about a close sent since.
// It reports false if c isn't closing towards tuple or has no such address.
func (c *Conn) closeToValidated(tuple pathTuple, isClose bool) bool {
	s := c.closing
	if !c.Closing() || s.network == nil {
		return false
	}
	if s.unsettled && isClose && *s.network == tuple {
		// That close never left. Once none has, or may yet, it's sent
		// again, once.
		s.validatedRefused++
		if s.validatedSent() {
			return true
		}
		s.unsettled = false
		s.nextPacket, s.sent, s.pending, s.nextResponse = 0, false, true, time.Time{}
		return true
	}
	if s.validated == nil {
		return false
	}
	if *s.validated == tuple {
		// It may work later: what arrives from there is still answered, and
		// the close still turns there if it can't go on. An answer due now
		// was asked for after this write was built.
		if isClose {
			s.validatedRefused++
			if s.validatedBuilt == 1 {
				s.validatedNext = time.Time{}
				s.answerValidated = s.answerValidated || s.validatedHeard
			}
		}
		return true
	}
	if *s.network != tuple {
		return false
	}
	// The path goes back too: it answers what arrives from there
	// (receiveClosingMultipath).
	app := c.multipath.path(s.pathID).application
	app.network, *app.budget = s.validated, s.validatedBudget
	s.network, s.budget, s.packets = app.network, app.budget, s.validatedPackets
	// The limits on its answers stay as they were there, if any has left.
	s.responseCredit, s.sent, s.nextResponse = s.validatedCredit, s.validatedSent(), s.validatedNext
	if !s.sent {
		// Nothing has reached it that is known of, and no timer waits for
		// nextResponse: a peer that sends nothing would never be told.
		s.nextResponse = time.Time{}
	}
	s.nextPacket, s.pending, s.early = 0, !s.sent || s.answerValidated, s.validatedHeard
	s.unsettled = s.sent && c.queuedWrites > 0
	s.validated, s.validatedPackets, s.answerValidated = nil, nil, false
	return true
}

// closeAnswersValidated reports whether the next closing datagram goes to the
// path's validated address, where the peer was heard while the close goes to
// one it never validated: either may be where it is.
func (s *closingState) closeAnswersValidated(now time.Time) bool {
	if s.validated == nil || !s.answerValidated || !now.Before(s.until) {
		return false
	}
	size := len(s.validatedPackets[0])
	return s.validatedBudget.CanSend(size) && (!s.validatedSent() || s.validatedCredit.CanSend(size))
}

// nextValidatedClose returns that datagram (closeAnswersValidated).
func (c *Conn) nextValidatedClose(now time.Time) ([]byte, error) {
	s := c.closing
	packet := s.validatedPackets[0]
	if err := s.validatedBudget.Sent(len(packet)); err != nil {
		return nil, err
	}
	if s.validatedSent() {
		s.validatedCredit.Sent(len(packet))
	}
	s.validatedBuilt++
	s.answerValidated, s.validatedHeard, s.validatedNext = false, false, now.Add(s.interval)
	c.sentTotals.emitted(len(packet))
	c.publishStatistics()
	return clone(packet), nil
}

func (c *Conn) nextClosingDatagram(now time.Time) ([]byte, error) {
	s := c.closing
	if !now.Before(s.until) {
		c.Close()
		return nil, c.err
	}
	if !s.pending || now.Before(s.nextResponse) {
		return nil, nil
	}
	packet := s.packets[s.nextPacket]
	if !s.budget.CanSend(len(packet)) {
		return nil, nil
	}
	if s.sent && !s.responseCredit.CanSend(len(packet)) {
		return nil, nil
	}
	if err := s.budget.Sent(len(packet)); err != nil {
		return nil, err
	}
	if s.sent {
		s.responseCredit.Sent(len(packet))
	}
	s.nextPacket++
	if s.nextPacket == len(s.packets) {
		s.nextPacket = 0
		s.sent = true
		s.pending, s.early = false, false
		s.nextResponse = now.Add(s.interval)
		if s.unsettled { // one more that may reach validated
			s.validatedBuilt++
		}
	}
	// RFC 9000 permits identical protected close retransmissions. Copy so the
	// adapter cannot mutate the retained packet, and never reseal its nonce.
	c.sentTotals.emitted(len(packet))
	c.publishStatistics()
	return clone(packet), nil
}
func (c *Conn) receiveClosing(data []byte, now time.Time) (result error) {
	if !now.Before(c.closing.until) {
		c.Close()
		return c.err
	}
	if len(data) == 0 || uint64(len(data)) > c.config.Parameters.MaxUDPPayloadSize {
		return c.err
	}
	authenticated := false
	defer func() {
		if !authenticated && !c.closed && !c.Draining() && c.isStatelessReset(data) {
			result = c.beginDraining(ErrStatelessReset, now)
		}
	}()
	// This single-path engine relies on the adapter's peer-address association.
	first, err := c.parseHeader(data)
	if err != nil || !c.acceptCID(first) {
		return c.err
	}
	if c.config.Server && first.Type == wire.Initial && len(data) < 1200 {
		return c.err
	}
	c.budget.Received(len(data))
	c.closing.responseCredit.Received(len(data))
	for rest := data; len(rest) > 0; {
		h, err := c.parseHeader(rest)
		if err != nil {
			break
		}
		raw := rest[:h.PacketLen]
		rest = rest[h.PacketLen:]
		if !bytes.Equal(h.DCID, first.DCID) || !c.acceptCID(h) || (h.Long && h.Version != c.config.Version) {
			continue
		}
		if c.config.Server && h.Type == wire.Initial && len(data) < 1200 {
			continue
		}
		c.expireEarlyKeys(now)
		space, ok := spaceFor(h.Type)
		if !ok || c.packetReadKeys(h.Type, space) == nil {
			continue
		}
		keys := c.packetReadKeys(h.Type, space)
		if err := c.checkIntegrityLimit(keys); err != nil && c.failedAuth >= c.integrityLimit {
			c.Close()
			return c.err
		}
		_, plain, _, openErr := keys.Open(raw, h.PNOffset, c.spaces[space].received.Expected())
		if errors.Is(openErr, packet.ErrAuthentication) {
			c.failedAuth++
			if c.failedAuth >= c.integrityLimit {
				c.Close()
				return c.err
			}
		}
		if openErr != nil {
			if authenticatedOpenError(openErr) {
				authenticated = true
				c.authenticatedPackets++
			}
			continue
		}
		authenticated = true
		c.authenticatedPackets++
		for len(plain) > 0 {
			frame, n, err := wire.ConsumeFrame(plain)
			if err != nil {
				break
			}
			ctx := wire.FrameContext{PacketType: h.Type, SenderIsServer: !c.config.Server, ResetStreamAtEnabled: c.config.Parameters.ResetStreamAt, MaxDatagramFrameSize: c.config.Parameters.MaxDatagramFrameSize}
			if wire.ValidateFrame(frame, ctx, n) != nil {
				break
			}
			plain = plain[n:]
			if _, ok := frame.(wire.ConnectionCloseFrame); ok {
				return c.beginDraining(ErrPeerClosed, now)
			}
		}
	}
	c.closing.heard(now)
	return c.err
}
