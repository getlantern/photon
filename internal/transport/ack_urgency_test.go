package transport

import (
	"testing"
	"time"

	"github.com/getlantern/photon/internal/stream"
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
	b.LimitBurst(earlyBurst)
	if b.Stop(earlyBurst-1) || !b.Stop(earlyBurst) {
		t.Fatal("early cap")
	}
	b.EndBurst()
	if !b.Stop(1) {
		t.Fatal("EndBurst didn't end the burst")
	}
	b.Flush()
	b.Begin()
	if b.Stop(earlyBurst) {
		t.Fatal("Begin didn't reset")
	}
}
