package wire

import "testing"

// STREAM frames are allowed only in 0-RTT (from a client) and 1-RTT packets;
// ValidateFrame's STREAM shortcut must agree.
func TestValidateStreamFramePacketTypes(t *testing.T) {
	f := StreamFrame{StreamID: 4, Data: []byte("x")}
	for _, tc := range []struct {
		name   string
		ctx    FrameContext
		wantOK bool
	}{
		{"1-RTT", FrameContext{PacketType: OneRTT}, true},
		{"1-RTT from server", FrameContext{PacketType: OneRTT, SenderIsServer: true}, true},
		{"0-RTT from client", FrameContext{PacketType: ZeroRTT}, true},
		{"0-RTT from server", FrameContext{PacketType: ZeroRTT, SenderIsServer: true}, false},
		{"Initial", FrameContext{PacketType: Initial}, false},
		{"Handshake", FrameContext{PacketType: Handshake}, false},
		{"Retry", FrameContext{PacketType: Retry}, false},
		{"unknown packet type", FrameContext{PacketType: PacketType(99)}, false},
	} {
		if err := ValidateFrame(f, tc.ctx, 3); (err == nil) != tc.wantOK {
			t.Errorf("%s: ValidateFrame = %v, want ok %v", tc.name, err, tc.wantOK)
		}
	}
	if !AckEliciting(f) || ProbingFrame(f) {
		t.Fatal("STREAM must be ack-eliciting and not probing")
	}
}
