package transport

import (
	"errors"

	"github.com/getlantern/photon/internal/wire"
)

var errNoPathForControl = errors.New("quic: no path for control response")

// noCIDLeftError closes a connection whose peer retired every connection ID
// usable on the established tuple: the rest were sent to other addresses, and
// reusing one there would link them (RFC 9000, section 9.5).
func noCIDLeftError(frameType uint64) error {
	return &TransportError{Code: 0x10, FrameType: frameType, Reason: "no connection ID left for the established path"}
}

// queuePathControl selects a prepared sending context. Final path validation,
// amplification, congestion and pacing checks belong to the outgoing scheduler.
func (c *Conn) queuePathControl(preferred uint64, frame wire.Frame) error {
	usable := func(id uint64) bool {
		s := c.multipath.path(id)
		return s != nil && s.application != nil && c.multipath.abandonment(id) == nil && s.usable()
	}
	selected := preferred
	if !usable(preferred) || c.multipath.path(preferred).application.silent() {
		id, found := c.survivingPath(^uint64(0))
		if !found {
			return errNoPathForControl
		}
		if !usable(preferred) || c.controlRank(id, c.multipath.path(id)) > c.controlRank(preferred, c.multipath.path(preferred)) {
			selected = id
		}
	}
	return c.queueFrameOnPath(selected, frame)
}

// queueFrameOnPath preserves path affinity for challenge/response frames.
func (c *Conn) queueFrameOnPath(selected uint64, frame wire.Frame) error {
	state := c.multipath.path(selected)
	if state == nil || state.application == nil || c.multipath.abandonment(selected) != nil {
		return errNoPathForControl
	}
	frame = c.pathWireFrame(frame)
	encoded, err := frame.Append(nil)
	if err != nil {
		return err
	}
	if c.multipath.baseOnly {
		if err := wire.ValidateFrame(frame, wire.FrameContext{PacketType: wire.OneRTT, SenderIsServer: c.config.Server, ResetStreamAtEnabled: c.peerParams.ResetStreamAt, MaxDatagramFrameSize: c.peerParams.MaxDatagramFrameSize}, len(encoded)); err != nil {
			return err
		}
	}
	size := max(len(encoded), 32)
	if size > c.availableSendBytes() {
		return ErrSendBuffer
	}
	s := c.multipath.path(selected).application.space
	s.appendQueue(&sendItem{frame: frame, bytes: size, queued: true})
	c.countRetire(s.queue[len(s.queue)-1])
	if frame.Type() == 0x1a || frame.Type() == 0x1b {
		item := s.queue[len(s.queue)-1]
		// Responses retain arrival order and precede locally generated challenges.
		// New validation work must not displace a peer's pending response.
		index := 0
		for index < len(s.queue)-1 {
			if _, ok := s.queue[index].frame.(wire.PathResponseFrame); !ok {
				break
			}
			index++
		}
		copy(s.queue[index+1:], s.queue[index:len(s.queue)-1])
		s.queue[index] = item
		s.uniformTail = nil // reordered: choose afresh (prioritizeStreams)
	}
	c.queuedBytes += size
	return nil
}

func (p *pathCIDs) receivePathsBlocked(f wire.PathsBlockedFrame) error {
	if f.Maximum > p.localMax {
		return pathCIDViolation(f.Type(), "blocked path limit exceeds advertised maximum")
	}
	return nil // Informational; granting a larger limit is local policy.
}

func (p *pathCIDs) receivePathCIDsBlocked(f wire.PathCIDsBlockedFrame) error {
	if f.PathID > p.localMax {
		return pathCIDViolation(f.Type(), "blocked CID path exceeds advertised maximum")
	}
	if p.abandonment(f.PathID) != nil {
		return nil
	}
	var next uint64
	if s := p.path(f.PathID); s != nil && s.local.issued {
		next = s.local.highest + 1
	}
	if f.NextSequence > next {
		return pathCIDViolation(f.Type(), "blocked CID sequence exceeds next issuance")
	}
	return nil // Informational; no allocation or automatic amplification.
}
