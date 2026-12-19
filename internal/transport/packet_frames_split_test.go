package transport

import (
	"errors"
	"reflect"
	"testing"

	"github.com/getlantern/photon/internal/wire"
)

func appendFrames(t *testing.T, frames ...wire.Frame) []byte {
	t.Helper()
	var b []byte
	for _, f := range frames {
		var err error
		if b, err = f.Append(b); err != nil {
			t.Fatal(err)
		}
	}
	return b
}

// A STREAM-only packet's frames stay unboxed in streams; any other frame puts
// every frame, in order, in frames; and either way the result matches the
// generic parse.
func TestAppendPacketFramesSplit(t *testing.T) {
	ctx := wire.FrameContext{PacketType: wire.OneRTT}
	s1 := wire.StreamFrame{StreamID: 4, Offset: 0, Data: []byte("abc")}
	s2 := wire.StreamFrame{StreamID: 8, Offset: 9, Data: []byte("de"), Fin: true}
	ack := wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 1, Largest: 3}}}
	pad := []byte{0, 0, 0}
	tests := []struct {
		name       string
		plain      []byte
		wantSplit  bool
		wantFrames int
	}{
		{"stream only", appendFrames(t, s1, s2), true, 0},
		{"padded", append(append(append([]byte(nil), pad...), appendFrames(t, s1)...), pad...), true, 0},
		{"stream then ack", appendFrames(t, s1, ack, s2), false, 3},
		{"ack then stream", appendFrames(t, ack, s1), false, 2},
		{"ping only", appendFrames(t, wire.PingFrame{}), false, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			generic, genericEliciting, err := appendPacketFrames(nil, tt.plain, ctx)
			if err != nil {
				t.Fatal(err)
			}
			buffer := make([]wire.StreamFrame, 0, 4)
			frames, split, eliciting, err := appendPacketFramesSplit(nil, &buffer, tt.plain, ctx)
			if err != nil {
				t.Fatal(err)
			}
			if eliciting != genericEliciting {
				t.Fatalf("eliciting %v, generic %v", eliciting, genericEliciting)
			}
			if (split != nil) != tt.wantSplit || len(frames) != tt.wantFrames {
				t.Fatalf("split %v, %d frames", split != nil, len(frames))
			}
			// Either form holds the generic parse's frames in its order.
			got := frames
			if split != nil {
				got = nil
				for _, f := range *split {
					got = append(got, f)
				}
			}
			if !reflect.DeepEqual(got, generic) {
				t.Fatalf("frames %#v, generic %#v", got, generic)
			}
			if split == nil && len(buffer) != 0 {
				t.Fatalf("stream buffer left with %d frames", len(buffer))
			}
		})
	}
}

// A malformed or misplaced STREAM frame fails as the generic parse does, and
// a nil buffer parses as appendPacketFrames.
func TestAppendPacketFramesSplitErrors(t *testing.T) {
	valid := appendFrames(t, wire.StreamFrame{StreamID: 4, Data: []byte("abc")})
	cases := []struct {
		name  string
		plain []byte
		ctx   wire.FrameContext
	}{
		{"truncated", valid[:len(valid)-1], wire.FrameContext{PacketType: wire.OneRTT}},
		{"in a handshake packet", valid, wire.FrameContext{PacketType: wire.Handshake}},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			_, _, want := appendPacketFrames(nil, tt.plain, tt.ctx)
			buffer := make([]wire.StreamFrame, 0, 4)
			_, _, _, got := appendPacketFramesSplit(nil, &buffer, tt.plain, tt.ctx)
			var w, g *TransportError
			if want == nil || !errors.As(want, &w) || !errors.As(got, &g) || *w != *g {
				t.Fatalf("error %v, generic %v", got, want)
			}
		})
	}
	frames, split, _, err := appendPacketFramesSplit(nil, nil, valid, wire.FrameContext{PacketType: wire.OneRTT})
	if err != nil || split != nil || len(frames) != 1 {
		t.Fatalf("nil buffer: %d frames, split %v, %v", len(frames), split != nil, err)
	}
}
