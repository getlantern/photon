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
	if len(plain) == 0 {
		return nil, false, &TransportError{Code: 0xa, Reason: "packet payload has no frames"}
	}
	eliciting := false
	for len(plain) > 0 {
		if plain[0] == 0 {
			// A run of PADDING frames, one byte each, is checked once and
			// skipped together: a padded packet carries dozens of them, and
			// a GSO sender pads every full packet (batch_send.go).
			if err := wire.ValidateFrame(wire.PaddingFrame{}, ctx, 1); err != nil {
				return nil, false, &TransportError{Code: 0xa, Reason: err.Error()}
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
			return nil, false, &TransportError{Code: 7, FrameType: typ, Reason: err.Error()}
		}
		if err := wire.ValidateFrame(f, ctx, n); err != nil {
			return nil, false, &TransportError{Code: 0xa, FrameType: f.Type(), Reason: err.Error()}
		}
		eliciting = eliciting || wire.AckEliciting(f)
		if f.Type() != 0 {
			frames = append(frames, f)
		}
		plain = plain[n:]
	}
	return frames, eliciting, nil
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
