package transport

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/getlantern/photon/internal/wire"
)

// parseFramesOneByOne is parsePacketFrames without the PADDING shortcut, as
// it was: every frame, PADDING bytes included, consumed and validated alone.
func parseFramesOneByOne(plain []byte, ctx wire.FrameContext) ([]wire.Frame, bool, error) {
	var frames []wire.Frame
	eliciting := false
	for len(plain) > 0 {
		f, n, err := wire.ConsumeFrame(plain)
		if err != nil {
			return nil, false, err
		}
		if err := wire.ValidateFrame(f, ctx, n); err != nil {
			return nil, false, err
		}
		eliciting = eliciting || wire.AckEliciting(f)
		if f.Type() != 0 {
			frames = append(frames, f)
		}
		plain = plain[n:]
	}
	return frames, eliciting, nil
}

// Skipping a run of PADDING together gives what parsing it a byte at a time
// does: the same frames, ack-eliciting result and errors, wherever the
// padding sits.
func TestPaddingRunsParseAsBefore(t *testing.T) {
	stream, err := wire.StreamFrame{StreamID: 4, Offset: 1200, Data: bytes.Repeat([]byte{7}, 100)}.Append(nil)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 1, Largest: 9}}}.Append(nil)
	if err != nil {
		t.Fatal(err)
	}
	pad := make([]byte, 25)
	cat := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	oneRTT := wire.FrameContext{PacketType: wire.OneRTT}
	for name, tc := range map[string]struct {
		plain []byte
		ctx   wire.FrameContext
	}{
		"padding first":      {cat(pad, stream), oneRTT},
		"padding between":    {cat(ack, pad, stream), oneRTT},
		"padding last":       {cat(stream, pad), oneRTT},
		"padding only":       {pad, oneRTT},
		"one byte of it":     {cat(pad[:1], ack), oneRTT},
		"a forbidden packet": {cat(pad, stream), wire.FrameContext{PacketType: wire.Retry}},
		"handshake, ACK":     {cat(pad, ack), wire.FrameContext{PacketType: wire.Handshake}},
	} {
		t.Run(name, func(t *testing.T) {
			wantFrames, wantEliciting, wantErr := parseFramesOneByOne(tc.plain, tc.ctx)
			frames, eliciting, err := parsePacketFrames(tc.plain, tc.ctx)
			if (err == nil) != (wantErr == nil) {
				t.Fatal("error", err, "want", wantErr)
			}
			if err == nil && (eliciting != wantEliciting || !reflect.DeepEqual(frames, wantFrames)) {
				t.Fatalf("parsed %v (eliciting %t), want %v (%t)", frames, eliciting, wantFrames, wantEliciting)
			}
		})
	}
}

func BenchmarkParsePaddedPacket(b *testing.B) {
	stream, _ := wire.StreamFrame{StreamID: 4, Offset: 1 << 20, Data: make([]byte, 1392)}.Append(nil)
	plain := append(make([]byte, 25), stream...)
	ctx := wire.FrameContext{PacketType: wire.OneRTT}
	for b.Loop() {
		if _, _, err := parsePacketFrames(plain, ctx); err != nil {
			b.Fatal(err)
		}
	}
}
