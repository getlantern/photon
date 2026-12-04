package transport

import (
	"time"

	"github.com/getlantern/photon/internal/stream"
)

const partialResetControlCharge = 32

// Reservations count against admission without representing pending packets.
func (c *Conn) availableSendBytes() int {
	return maxSendBytes - c.queuedBytes - c.reservedResetBytes
}

// availableStreamBytes is how much more stream data may be queued: up to
// streamSendLimit, and within availableSendBytes. Control frames use the
// latter alone, so a window that shrinks below what is already queued
// holds back only new stream data.
func (c *Conn) availableStreamBytes() int {
	return min(c.availableSendBytes(), c.streamSendLimit()-c.queuedBytes-c.reservedResetBytes)
}

// streamSendLimit follows the congestion window, summed over paths, so a
// connection buffers about what its paths can carry: a window grows only as
// the peer acknowledges data, so one that never does holds the connection to
// minStreamSendBytes.
func (c *Conn) streamSendLimit() int {
	var window uint64
	if c.multipath != nil {
		if state, ok := c.multipath.only(); ok {
			if state.application != nil && c.multipath.abandonment(0) == nil {
				window = state.application.congestion.Window()
			}
			return int(min(max(streamSendWindows*window, minStreamSendBytes), maxSendBytes-controlReserve))
		}
		for id, state := range c.multipath.paths {
			// An abandoned path keeps its state until retention ends but
			// carries no new data.
			if state.application != nil && c.multipath.abandonment(id) == nil {
				window += state.application.congestion.Window()
			}
		}
	} else {
		window = c.congestion.Window()
	}
	return int(min(max(streamSendWindows*window, minStreamSendBytes), maxSendBytes-controlReserve))
}
func (c *Conn) releaseResetReservation(s *streamState) {
	if s.resetReserved {
		s.resetReserved = false
		c.reservedResetBytes -= partialResetControlCharge
	}
}

// SetReliableBoundary snapshots bytes committed so far. A boundary can increase
// until cancellation; cancellation freezes it. Unsupported peers ignore it.
func (c *Conn) SetReliableBoundary(id uint64) error {
	if err := c.check(); err != nil {
		return err
	}
	s := c.streams.objects[id]
	if s == nil || s.send == nil {
		return stream.ErrStreamState
	}
	if !c.peerResetCapability() || s.resetQueued || s.send.Complete() {
		return nil
	}
	s.reliableBoundary = s.send.Offset()
	return nil
}

// CancelWriteReliable implements application cancellation while STOP_SENDING
// continues to use ordinary cancellation and abandons the reliable prefix.
func (c *Conn) CancelWriteReliable(id, code uint64) error {
	if err := c.check(); err != nil {
		return err
	}
	s := c.streams.objects[id]
	if s == nil || s.send == nil {
		return stream.ErrStreamState
	}
	if s.resetQueued || s.send.Complete() {
		return nil
	}
	if s.reliableBoundary != 0 && c.peerAllowsPartialReset() {
		return c.CancelWriteAt(id, code, s.reliableBoundary)
	}
	return c.CancelWrite(id, code)
}

// PartialResetCapabilities reports independent local and remote receive support.
// It must be called on the connection owner, like other negotiated state accessors.
func (c *Conn) PartialResetCapabilities() (local, remote bool) {
	return c.config.Parameters.ResetStreamAt, c.peerResetCapability()
}

// PartialResetAllowed reports whether CancelWriteReliable may send this peer
// RESET_STREAM_AT now. Call it on the owner.
func (c *Conn) PartialResetAllowed() bool { return c.peerAllowsPartialReset() }

// StreamCreditBlocked reports whether stream id's next byte waits on the
// peer's flow-control credit, the stream's own or the connection's, rather
// than on anything local. Call it on the owner.
func (c *Conn) StreamCreditBlocked(id uint64) bool {
	s := c.streams.objects[id]
	if s == nil || s.send == nil {
		return false
	}
	return s.send.Offset() == s.send.Limit() || c.streams.send.Used() == c.streams.send.Limit()
}

// ResetPendingTimeout is how long a pending reliable reset may wait on the
// peer's credit before giving up the rest of its prefix: three PTOs, the
// period RFC 9000 uses to retain a closing connection's state. Call it on the
// owner.
func (c *Conn) ResetPendingTimeout() time.Duration {
	maxDelay := 25 * time.Millisecond
	if c.peerParams != nil {
		maxDelay = time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
	}
	return triple(c.retentionPTO(true, maxDelay))
}

// ReliableBoundary returns stream id's reliable boundary, the reliable size a
// partial reset would carry, and whether the stream's send side is still
// known. Call it on the owner.
func (c *Conn) ReliableBoundary(id uint64) (uint64, bool) {
	s := c.streams.objects[id]
	if s == nil || s.send == nil {
		return 0, false
	}
	return s.reliableBoundary, true
}
