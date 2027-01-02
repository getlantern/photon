package transport

import (
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
)

// Past ackDecimationAfter packets, an application space acknowledges every
// ackDecimationThreshold-th packet, or after a quarter of the minimum RTT, a sixteenth from the second packet
// (at least ackDecimationMinDelay, at most the advertised delay); before
// that, every second. Out-of-order and CE-marked packets are acknowledged at
// once throughout, and other spaces never decimate.
func TestACKDecimation(t *testing.T) {
	now := time.Unix(100, 0)
	const delay = 24 * time.Millisecond
	// deliver records n in-order packets from pn and reports the packets
	// received when the ACK fell pending, -1 if it never did.
	deliver := func(s *numberSpace, space int, pn uint64, n int, minRTT time.Duration) int {
		for i := 0; i < n; i++ {
			s.scheduleACK(space, pn+uint64(i), pn+uint64(i)-1, true, ECNUnknown, now, delay, minRTT)
			if s.ackPending {
				return i + 1
			}
		}
		return -1
	}
	var s numberSpace
	pn := uint64(1)
	// All but the last pair before the threshold, each pair acknowledged.
	for s.elicitingReceived < ackDecimationAfter-2 {
		if got := deliver(&s, applicationSpace, pn, ackElicitingThreshold, 0); got != ackElicitingThreshold {
			t.Fatalf("before decimation: ACK after %d packets, want %d", got, ackElicitingThreshold)
		}
		pn += ackElicitingThreshold
		s.clearACK()
	}
	// The last pair: its second packet is the last that the default covers.
	if got := deliver(&s, applicationSpace, pn, ackElicitingThreshold, 0); got != ackElicitingThreshold {
		t.Fatalf("last pair before decimation: ACK after %d packets, want %d", got, ackElicitingThreshold)
	}
	pn += ackElicitingThreshold
	s.clearACK()
	if got := deliver(&s, applicationSpace, pn, ackDecimationThreshold, 0); got != ackDecimationThreshold {
		t.Fatalf("decimated: ACK after %d packets, want %d", got, ackDecimationThreshold)
	}
	pn += ackDecimationThreshold
	s.clearACK()

	// The delay is a quarter of the minimum RTT for one packet and a
	// sixteenth for more, within its bounds.
	for _, tc := range []struct{ minRTT, one, two time.Duration }{
		{0, delay, delay},
		{40 * time.Millisecond, 10 * time.Millisecond, 2500 * time.Microsecond},
		{time.Millisecond, ackDecimationMinDelay, ackDecimationMinDelay},
		{time.Second, delay, delay},
	} {
		for i, want := range []time.Duration{tc.one, tc.two} {
			deliver(&s, applicationSpace, pn, 1, tc.minRTT)
			pn++
			if got := s.ackDueAt.Sub(now); got != want {
				t.Fatalf("minRTT %v, packet %d: ACK due after %v, want %v", tc.minRTT, i+1, got, want)
			}
		}
		s.clearACK()
	}

	// A pending deadline tightens when the minimum RTT drops, and never
	// moves later.
	deliver(&s, applicationSpace, pn, 1, 40*time.Millisecond)
	deliver(&s, applicationSpace, pn+1, 1, 4*time.Millisecond)
	if got := s.ackDueAt.Sub(now); got != ackDecimationMinDelay {
		t.Fatalf("deadline after the RTT fell: %v, want %v", got, ackDecimationMinDelay)
	}
	deliver(&s, applicationSpace, pn+2, 1, 0)
	if got := s.ackDueAt.Sub(now); got != ackDecimationMinDelay {
		t.Fatalf("deadline moved later: %v", got)
	}
	pn += 3
	s.clearACK()

	// A sampled minimum RTT of zero is known, not missing.
	r := &recovery.Sent{}
	if minimumRTT(r) != 0 {
		t.Fatal("unsampled RTT reported as known")
	}
	r.RTT.Sampled = true
	if minimumRTT(r) <= 0 {
		t.Fatal("a zero RTT sample reported as unsampled")
	}

	// Out of order and CE are acknowledged at once.
	s.scheduleACK(applicationSpace, pn+5, pn-1, true, ECNUnknown, now, delay, 0)
	if !s.ackPending {
		t.Fatal("out-of-order packet not acknowledged at once")
	}
	s.clearACK()
	s.scheduleACK(applicationSpace, pn+6, pn+5, true, ECNCE, now, delay, 0)
	if !s.ackPending {
		t.Fatal("CE-marked packet not acknowledged at once")
	}

	// Other spaces acknowledge every packet.
	var h numberSpace
	h.elicitingReceived = ackDecimationAfter
	if got := deliver(&h, handshakeSpace, 1, 3, 0); got != 1 {
		t.Fatalf("handshake space: ACK after %d packets, want 1", got)
	}
}

// The 50th packet is the last acknowledged in pairs. The count is fixed here:
// starting later fills slow return paths with ACKs (ackDecimationAfter).
func TestACKDecimationStartsAfter50Packets(t *testing.T) {
	now := time.Unix(100, 0)
	var s numberSpace
	for pn := uint64(1); pn <= 52; pn++ {
		urgency := s.scheduleACK(applicationSpace, pn, pn-1, true, ECNUnknown, now, 24*time.Millisecond, 0)
		if early := urgency == ackEarly; early != (pn <= 50) {
			t.Fatalf("packet %d: urgency %v", pn, urgency)
		}
		if want := pn <= 50 && pn%2 == 0; s.ackPending != want {
			t.Fatalf("packet %d: ACK pending %v, want %v", pn, s.ackPending, want)
		}
		if s.ackPending {
			s.clearACK()
		}
	}
}
