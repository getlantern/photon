package transport

import (
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/wire"
)

// scheduleACK reports what the owner's receive burst should do about the ACK
// it owes: end it for an out-of-order or CE-marked application packet, cap it
// for a young connection, leave it otherwise.
func TestScheduleACKUrgency(t *testing.T) {
	now := time.Unix(100, 0)
	steady := func() *numberSpace { return &numberSpace{elicitingReceived: ackDecimationAfter} }
	for _, tc := range []struct {
		name  string
		s     *numberSpace
		space int
		pn    uint64
		mark  ECN
		want  ackUrgency
	}{
		{"steady, in order", steady(), applicationSpace, 11, ECNNotECT, ackNotUrgent},
		{"steady, out of order", steady(), applicationSpace, 13, ECNNotECT, ackUrgent},
		{"steady, CE", steady(), applicationSpace, 11, ECNCE, ackUrgent},
		{"handshake space (capped as before)", steady(), handshakeSpace, 11, ECNNotECT, ackEarly},
		{"young connection", &numberSpace{}, applicationSpace, 11, ECNNotECT, ackEarly},
		{"young, out of order", &numberSpace{}, applicationSpace, 13, ECNNotECT, ackUrgent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.s.scheduleACK(tc.space, tc.pn, 10, true, tc.mark, now, 25*time.Millisecond, time.Millisecond); got != tc.want {
				t.Fatalf("urgency %d, want %d", got, tc.want)
			}
		})
	}
}

// The burst ends after an urgent ACK, stops at the cap for a young
// connection, and otherwise runs to its full length; Begin resets both.
func TestWakeBatchStop(t *testing.T) {
	var b stream.WakeBatch
	b.Begin()
	if b.Stop(maxReceiveBurst - 1) {
		t.Fatal("stopped with nothing asking")
	}
	b.LimitBurst(cappedBurst)
	if b.Stop(cappedBurst-1) || !b.Stop(cappedBurst) {
		t.Fatal("early cap")
	}
	b.EndBurst()
	if !b.Stop(1) {
		t.Fatal("EndBurst didn't end the burst")
	}
	b.Flush()
	b.Begin()
	if b.Stop(cappedBurst) {
		t.Fatal("Begin didn't reset")
	}
}

// A long header counts for more of the burst than an established packet.
func TestBurstWeight(t *testing.T) {
	if burstWeight(false) != 1 || burstWeight(true) != longHeaderWeight || maxReceiveBurst/longHeaderWeight != cappedBurst {
		t.Fatal("weights", burstWeight(false), burstWeight(true))
	}
}

// Delivering a DATAGRAM frame caps the open burst, so a parked reader drains
// the bounded queue before it overflows.
func TestDatagramCapsBurst(t *testing.T) {
	var b stream.WakeBatch
	c := &Conn{}
	c.config.wakes = &b
	b.Begin()
	c.receiveDatagram([]byte("message"))
	if b.Stop(cappedBurst-1) || !b.Stop(cappedBurst) {
		t.Fatal("a DATAGRAM didn't cap the burst at", cappedBurst)
	}
}

// Capturing a raw (non-QUIC) packet caps the open burst likewise.
func TestRawCaptureCapsBurst(t *testing.T) {
	e, _ := readyServerEndpoint(t, netip.MustParseAddrPort("192.0.2.1:4433"))
	s := &UDPServer{endpoint: e, nonQUIC: &nonQUICQueue{}}
	s.wakes.Begin()
	raw := make([]byte, 40) // QUIC bit clear, no routed CID
	if !s.captureNonQUIC(raw, netip.MustParseAddrPort("192.0.2.9:443"), netip.MustParseAddrPort("192.0.2.7:9")) {
		t.Fatal("not captured")
	}
	if s.wakes.Stop(cappedBurst-1) || !s.wakes.Stop(cappedBurst) {
		t.Fatal("a raw capture didn't cap the burst at", cappedBurst)
	}
}

// On the path engine (the receive path a confirmed connection takes), a
// packet out of order ends the open burst too.
func TestPathEngineGapEndsBurst(t *testing.T) {
	c, peer := testPair(t, wire.Version1, streamParameters())
	drivePair(t, c, peer, false, false)
	local, remote := netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.2:444")
	if err := c.activateBasePath(local, remote); err != nil {
		t.Fatal(err)
	}
	if err := peer.activateBasePath(remote, local); err != nil {
		t.Fatal(err)
	}
	var b stream.WakeBatch
	c.config.wakes = &b
	b.Begin()
	largest, _ := c.multipath.path(0).application.space.received.Largest()
	now := time.Unix(101, 0)
	if err := c.handleBoundMultipathPacketECN(makePeerPacket(t, peer, applicationSpace, largest+1, wire.PingFrame{}), local, remote, now, ECNUnknown); err != nil {
		t.Fatal(err)
	}
	if b.Stop(1) {
		t.Fatal("an in-order packet ended the burst")
	}
	if err := c.handleBoundMultipathPacketECN(makePeerPacket(t, peer, applicationSpace, largest+3, wire.PingFrame{}), local, remote, now, ECNUnknown); err != nil {
		t.Fatal(err)
	}
	if !b.Stop(1) {
		t.Fatal("a packet out of order didn't end the burst")
	}
}
