package transport

import (
	"errors"

	"github.com/getlantern/photon/internal/packet"
	"github.com/getlantern/photon/internal/wire"
)

// parsePacketFrames checks the entire authenticated payload before the caller
// applies frame side effects. Byte fields borrow the owned plaintext buffer.
func parsePacketFrames(plain []byte, ctx wire.FrameContext) ([]wire.Frame, bool, error) {
	return appendPacketFrames(nil, plain, ctx)
}

// appendPacketFrames parses into frames, which a caller may lend from a
// buffer it reuses across packets.
func appendPacketFrames(frames []wire.Frame, plain []byte, ctx wire.FrameContext) ([]wire.Frame, bool, error) {
	frames, _, eliciting, err := appendPacketFramesSplit(frames, nil, plain, ctx)
	return frames, eliciting, err
}

// appendPacketFramesSplit is appendPacketFrames that, given streams (a
// buffer the caller lends; nil parses as appendPacketFrames does), keeps a
// packet's leading STREAM frames there rather than boxing each into a Frame,
// a heap allocation per frame. The first frame of another kind moves them
// into frames, in order, and parsing continues there: a packet yields STREAM
// frames in streams or every frame in frames, never both.
func appendPacketFramesSplit(frames []wire.Frame, streams *[]wire.StreamFrame, plain []byte, ctx wire.FrameContext) ([]wire.Frame, *[]wire.StreamFrame, bool, error) {
	if len(plain) == 0 {
		return nil, streams, false, &TransportError{Code: 0xa, Reason: "packet payload has no frames"}
	}
	eliciting := false
	for len(plain) > 0 {
		if streams != nil && plain[0] >= 0x08 && plain[0] <= 0x0f {
			f, n, err := wire.ConsumeStreamFrame(plain)
			if err == nil {
				if err := wire.ValidateStreamFrame(f, ctx, n); err != nil {
					return nil, streams, false, &TransportError{Code: 0xa, FrameType: f.Type(), Reason: err.Error()}
				}
				eliciting = true
				*streams = append(*streams, f)
				plain = plain[n:]
				continue
			}
			// The generic parse below reports the error as it always has.
		}
		if streams != nil && plain[0] != 0 {
			for _, f := range *streams {
				frames = append(frames, f)
			}
			clear(*streams)
			*streams = (*streams)[:0]
			streams = nil
		}
		if plain[0] == 0 {
			// A run of PADDING frames, one byte each, is checked once and
			// skipped together: a padded packet carries dozens of them, and
			// a GSO sender pads every full packet (batch_send.go).
			if err := wire.ValidateFrame(wire.PaddingFrame{}, ctx, 1); err != nil {
				return nil, streams, false, &TransportError{Code: 0xa, Reason: err.Error()}
			}
			n := 1
			for n < len(plain) && plain[n] == 0 {
				n++
			}
			plain = plain[n:]
			continue
		}
		f, n, err := wire.ConsumeFrame(plain)
		if err != nil {
			var fe *wire.FrameError
			var typ uint64
			if errors.As(err, &fe) {
				typ = fe.FrameType
			}
			return nil, streams, false, &TransportError{Code: 7, FrameType: typ, Reason: err.Error()}
		}
		if err := wire.ValidateFrame(f, ctx, n); err != nil {
			return nil, streams, false, &TransportError{Code: 0xa, FrameType: f.Type(), Reason: err.Error()}
		}
		eliciting = eliciting || wire.AckEliciting(f)
		if f.Type() != 0 {
			frames = append(frames, f)
		}
		plain = plain[n:]
	}
	return frames, streams, eliciting, nil
}

// authenticatedOpenError identifies errors reported only after AEAD verification.
// They still establish authentication for reset-routing precedence.
func authenticatedOpenError(err error) bool {
	return errors.Is(err, packet.ErrReservedBits) || errors.Is(err, ErrKeyUpdate)
}

// packetOpenFailure counts a packet's failed authentication once, regardless
// of how many current/previous/next key candidates were tried. Nil means drop.
func (c *Conn) packetOpenFailure(err error) error {
	if authenticatedOpenError(err) {
		c.authenticatedPackets++
	}
	if errors.Is(err, packet.ErrAuthentication) {
		c.failedAuth++
		if c.failedAuth >= c.integrityLimit {
			return c.fail(aeadLimitError())
		}
	}
	if errors.Is(err, ErrKeyUpdate) {
		return c.fail(&TransportError{Code: 0xe, Reason: err.Error()})
	}
	if errors.Is(err, packet.ErrReservedBits) {
		return c.fail(&TransportError{Code: 0xa, Reason: err.Error()})
	}
	return nil
}
