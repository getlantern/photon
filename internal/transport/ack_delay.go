package transport

import (
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// RFC 9000 section 13.2.1 lets a receiver hold the ACK for an ack-eliciting
// application packet for up to its advertised max_ack_delay, but it SHOULD
// acknowledge at once after every second one; acknowledging every packet
// instead roughly doubles the datagrams a bulk transfer sends in the reverse
// direction. A packet that arrives out of order (a duplicate always does, so
// its ACK may replace a lost one) or marked ECN-CE is acknowledged at once, as
// are Initial and Handshake packets. A max_ack_delay of zero makes every
// deadline already due.
const ackElicitingThreshold = 2

// Past the start of a connection, a receiver acknowledging every second
// packet sends a bulk transfer's sender one ACK per two data packets, each a
// syscall here and a receive and ACK processing there: on Linux, Bulk sent
// three times as many ACKs as quic-go, whose run loop drains up to 32 queued
// packets before it sends. So, as Chromium's QUIC does (ACK decimation), once
// ackDecimationAfter ack-eliciting packets have arrived in the application
// space, the threshold is ackDecimationThreshold and an ACK waits at most a
// quarter of the minimum RTT, or a sixteenth once it covers
// ackElicitingThreshold packets (within ackDecimationMinDelay and the
// max_ack_delay this endpoint advertises). RFC 9000 section 13.2.2 permits
// this; out-of-order and ECN-CE packets are still acknowledged at once, so
// loss and congestion signals are not delayed, and the sender paces rather
// than bursting on the rarer ACKs. The first ackDecimationAfter packets,
// slow start's early rounds, keep the RFC's default. Every 20th, rather
// than Chromium's 10th: on a 4-vCPU Linux host that cut a further 4% of
// Bulk's CPU and 4% of 100 connections', and photon still sent more ACKs
// than quic-go's 1 in 27.
//
// On a slow link the wait decides, not the count: at 30 Mbit/s, 20 packets
// take 8 ms. Chromium's quarter of an RTT there leaves a sender whose window
// is near the path's capacity, as after a small buffer overflows, with nothing
// to send until each ACK. A sixteenth keeps it sending, and costs no CPU
// where that matters, since fast links reach the count first. A lone packet
// still waits the quarter, for a second one or a response to carry its ACK:
// otherwise a link slower than a packet per wait would get an ACK for each.
//
// The early ACKs cost a slow return path, which they fill: on simulated links
// (2027-01-01) with 250 kbit/s back for 30 Mbit/s, transfers of 300 KB to 2 MB
// took 6 to 12% less time starting after 50 packets than after 100, and 18 to
// 29% more after 200. Starting after 25 or 10 gained nothing further. Links
// with a fast return path, and ones with loss, were the same within noise at
// 50; starting later than 100 gained them 1 to 2%.
const (
	ackDecimationAfter     = 50
	ackDecimationThreshold = 20
	ackDecimationMinDelay  = time.Millisecond
)

// scheduleACK records an ack-eliciting packet the space has just recorded and
// decides when to acknowledge it: now (ackPending), or by ackDueAt. previous is
// the largest packet number recorded before it, if any.
// minRTT is the space's minimum RTT, zero if none is known.
// ackUrgency is how soon an ACK scheduleACK owes should leave, against the
// owner's receive burst.
type ackUrgency int

const (
	ackNotUrgent ackUrgency = iota
	// ackEarly: the connection still acknowledges every second packet
	// (ackDecimationAfter); its burst is capped as it was before larger
	// bursts, so its ACKs keep clocking the peer's slow start.
	ackEarly
	// ackUrgent: owed at once for a loss or congestion signal (an
	// application packet out of order or marked CE): the burst ends after
	// this datagram.
	ackUrgent
)

// cappedBurst is the receive burst before 64 (maxReceiveBurst), kept where a
// larger one could cost: a connection still in its first ackDecimationAfter
// packets, and bursts delivering DATAGRAM frames or raw packets, whose
// bounded queues (maxBufferedDatagrams, the raw queue) a parked reader must
// get the chance to drain.
const cappedBurst = 16

// It reports how urgent the ACK it owes is (ackUrgency).
func (s *numberSpace) scheduleACK(space int, pn, previous uint64, hadPrevious bool, marking ECN, now time.Time, delay, minRTT time.Duration) ackUrgency {
	// The regime comes from the packets before this one: the first
	// ackDecimationAfter all keep the RFC's default.
	decimate := space == applicationSpace && s.elicitingReceived >= ackDecimationAfter
	if s.elicitingReceived < ackDecimationAfter {
		s.elicitingReceived++
	}
	outOfOrder := hadPrevious && pn != previous+1
	urgency := ackNotUrgent
	if !decimate {
		urgency = ackEarly
	}
	// Loss and congestion signals: an Initial or Handshake ACK goes out
	// with the burst's send pass, as it always has.
	if space == applicationSpace && (outOfOrder || marking == ECNCE) {
		urgency = ackUrgent
	}
	if s.ackPending {
		return urgency
	}
	s.unackedEliciting++
	threshold := ackElicitingThreshold
	if decimate {
		threshold = ackDecimationThreshold
		if minRTT > 0 {
			wait := minRTT / 4
			if s.unackedEliciting >= ackElicitingThreshold {
				wait = minRTT / 16
			}
			delay = min(delay, max(wait, ackDecimationMinDelay))
		}
	}
	if space != applicationSpace || outOfOrder || marking == ECNCE || s.unackedEliciting >= threshold {
		s.ackPending = true
		s.ackDueAt = time.Time{}
		return urgency
	}
	// A deadline only ever moves earlier: a lower minimum RTT, or the
	// decimated delay starting, tightens a pending one.
	if due := now.Add(delay); s.ackDueAt.IsZero() || due.Before(s.ackDueAt) {
		s.ackDueAt = due
	}
	return urgency
}

// endBurstIfUrgent shortens the owner's receive burst for an ACK that
// shouldn't wait for all of it (scheduleACK).
func (c *Conn) endBurstIfUrgent(u ackUrgency) {
	b := c.config.wakes
	if b == nil {
		return
	}
	switch u {
	case ackUrgent:
		b.EndBurst()
	case ackEarly:
		b.LimitBurst(cappedBurst)
	}
}

// minimumRTT is r's minimum RTT, or zero before its first sample. A sampled
// minimum of zero, which a loopback path can measure, is reported as a
// nanosecond, so it still means "known".
func minimumRTT(r *recovery.Sent) time.Duration {
	if r == nil || !r.RTT.Sampled {
		return 0
	}
	return max(r.RTT.Minimum, time.Nanosecond)
}

// clearACK forgets any pending or delayed ACK, once an ACK is sent or the space
// stops acknowledging.
func (s *numberSpace) clearACK() {
	s.ackPending = false
	s.unackedEliciting = 0
	s.ackDueAt = time.Time{}
}

// expireACKDelay makes a delayed ACK pending once it is due.
func (s *numberSpace) expireACKDelay(now time.Time) {
	if !s.ackDueAt.IsZero() && !now.Before(s.ackDueAt) {
		s.ackPending = true
		s.ackDueAt = time.Time{}
	}
}

// ackDelay is how long an application ACK may wait: the max_ack_delay this
// endpoint advertises, less a millisecond for the owner's timer granularity.
func (c *Conn) ackDelay() time.Duration {
	return time.Duration(c.config.Parameters.MaxAckDelay)*time.Millisecond - time.Millisecond
}

// expireACKDelays makes every due delayed application ACK pending, so a past
// deadline leaves RecoveryDeadline even when no packet can be sent yet.
func (c *Conn) expireACKDelays(now time.Time) {
	c.spaces[applicationSpace].expireACKDelay(now)
	if c.multipath != nil {
		for _, state := range c.multipath.all() {
			if app := state.application; app != nil {
				app.space.expireACKDelay(now)
			}
		}
	}
}

// ackDeadline is the earliest delayed application ACK, zero if none.
func (c *Conn) ackDeadline() time.Time {
	at := c.spaces[applicationSpace].ackDueAt
	if c.multipath != nil {
		for _, state := range c.multipath.all() {
			if app := state.application; app != nil && !app.space.ackDueAt.IsZero() && (at.IsZero() || app.space.ackDueAt.Before(at)) {
				at = app.space.ackDueAt
			}
		}
	}
	return at
}

// bundleACK appends the queued frame f to the packet payload, preceded by the
// ACK the space owes, due or not, so the ACK rides on data instead of taking a
// datagram of its own. It bundles only an ACK that already fits beside f:
// splitting f to make room would leave a small tail needing its own datagram,
// cost a delivery ledger, and happen before the packet is known to be
// sendable. An ACK that does not fit stays owed. bundled reports whether the
// ACK was added, and largest is its largest acknowledged packet number; the
// ACK itself is not returned, as it borrows the receive history's storage. room
// limits a handshake packet's size.
func (c *Conn) bundleACK(s *numberSpace, space int, early bool, item *sendItem, f wire.Frame, room int, now time.Time) (payload []byte, largest uint64, bundled bool, err error) {
	payload = c.payloadBuffer()
	if early || !ackBundleable(s, item, f) {
		payload, err = f.Append(payload)
		return payload, 0, false, err
	}
	ack, err := s.received.ackView(now, uint8(c.config.Parameters.AckDelayExponent))
	if err != nil {
		return nil, 0, false, err
	}
	if space != applicationSpace {
		ack.Delay = 0
	}
	if payload, err = ack.Append(payload); err != nil {
		return nil, 0, false, err
	}
	ackBytes := len(payload)
	if payload, err = f.Append(payload); err != nil {
		return nil, 0, false, err
	}
	if space != applicationSpace {
		header, err := c.makeHeader(space, s.nextPN, len(payload)+16)
		if err != nil {
			return nil, 0, false, err
		}
		if size := len(header) + len(payload) + 16; size <= room && c.budget.CanSend(size) {
			return payload, ack.Ranges[0].Largest, true, nil
		}
		payload, err = f.Append(payload[:0])
		return payload, 0, false, err
	}
	// A 1-RTT short header: first byte, the peer's CID, a 4-byte packet number.
	// The ACK must not hold back a packet that could leave without it, so the
	// bundled size must also pass congestion, pacing and the address budget.
	size := 1 + len(c.peerCID) + 4 + len(payload) + 16
	// The base-path rollback applies only once the handshake is confirmed.
	if size <= bundledSizeLimit(f, c.basePacketPayloadLimit(), size-ackBytes, c.confirmed) && c.canSendBundled(size, wire.InFlightFrame(f), now) {
		return payload, ack.Ranges[0].Largest, true, nil
	}
	payload, err = f.Append(payload[:0])
	return payload, 0, false, err
}

// bundlePathACK is bundleACK for a multipath packet on path ackPath: it
// rebuilds the payload with that path's owed ACK ahead of f when the result
// still fits the path and passes its congestion, pacing and address budget.
// Otherwise the payload is f alone and the ACK stays owed.
func (c *Conn) bundlePathACK(app *pathApplication, ackPath uint64, f wire.Frame, headerLen int, inFlight, probe bool, now time.Time) (payload []byte, largest uint64, bundled bool, err error) {
	ack, err := app.ack(ackPath, now, uint8(c.config.Parameters.AckDelayExponent))
	if err != nil {
		return nil, 0, false, err
	}
	if payload, err = c.appendPathACK(c.payloadBuffer(), ack); err != nil {
		return nil, 0, false, err
	}
	ackBytes := len(payload)
	if payload, err = f.Append(payload); err != nil {
		return nil, 0, false, err
	}
	size := headerLen + len(payload) + 16
	if size <= bundledSizeLimit(f, app.packetPayloadLimit(), size-ackBytes, true) && app.budget.CanSend(size) && app.windowAllows(size, inFlight, probe, f.Type() == 0x1b) &&
		(!inFlight || probe || app.pacer.DelayFor(now, app.congestion, app.sent.RTT.Smoothed, size) <= 0) {
		return payload, ack.Ranges[0].Largest, true, nil
	}
	payload, err = f.Append(c.payloadBuffer())
	return payload, 0, false, err
}

// minACKSize is the least an ACK frame takes: its type, largest number, delay,
// range count and first range. A packet without room for it isn't rebuilt to
// see whether the ACK fits.
const minACKSize = 5

// bundledSizeLimit caps a packet grown by a bundled ACK, where alone is the
// packet's size without the ACK. A packet within the minimum QUIC MTU, which
// every path supports, must stay within it unless its frame is STREAM data
// that a write rejected as too large can requeue (rollback, see
// HandleWriteError). A rejected DATAGRAM is dropped and any other frame's
// rejection removes the connection, so for those the ACK must not be what
// makes the packet too large. A packet already past the minimum MTU without
// the ACK may grow to limit, since its rejection does not depend on the ACK.
func bundledSizeLimit(f wire.Frame, limit, alone int, rollback bool) int {
	if alone > minimumQUICMTU {
		return limit
	}
	if _, stream := f.(wire.StreamFrame); stream && rollback {
		return limit
	}
	return min(limit, minimumQUICMTU)
}

// ackBundleable reports whether the queued frame f may carry the ACK the
// space owes, due or not, ahead of it. PATH_CHALLENGE and PATH_RESPONSE stay
// alone, since they are padded and sent for path validation.
func ackBundleable(s *numberSpace, item *sendItem, f wire.Frame) bool {
	if item == nil || !(s.ackPending || s.unackedEliciting > 0) || !wire.AckEliciting(f) {
		return false
	}
	switch f.(type) {
	case wire.PathChallengeFrame, wire.PathResponseFrame:
		return false
	}
	_, ok := s.received.Largest()
	return ok
}

// restoreBundledACK owes again an ACK whose packet a write rejected, at once
// rather than at its old deadline: the rejection is rare, and an early ACK is
// always allowed. If that ACK is what marked an ACK sent in this key phase
// (ackSent was false before it), it unmarks it; a key phase that has since
// moved on, identified by the key generation, keeps its own state.
func (c *Conn) restoreBundledACK(s *numberSpace, ackSent bool, generation uint64) {
	s.ackPending = true
	if !ackSent && c.applicationKeys.generation == generation {
		c.applicationKeys.ackSent = false
	}
}

// canSendBundled reports whether a packet of size, grown by a bundled ACK,
// still passes the congestion window, pacing and the anti-amplification
// budget, which NextDatagram checks after the payload is built.
func (c *Conn) canSendBundled(size int, inFlight bool, now time.Time) bool {
	if !c.congestion.CanSend(c.recovery.BytesInFlight, size, inFlight, false) || !c.budget.CanSend(size) {
		return false
	}
	return !inFlight || c.pacer.DelayFor(now, c.congestion, c.recovery.RTT.Smoothed, size) <= 0
}
