package recovery

import (
	"testing"
	"time"
)

// A path under a millisecond, where the hosts' own processing is most of the
// round trip, gets a window gain of four in every state but ProbeRTT, until a
// loss bounds its model; a path of a millisecond or more keeps the draft's
// gains. At 2 GB/s the bandwidth-delay product is a megabyte at 500 µs, so
// the offload floor (three 64 KB quanta) is far below every window here.
func TestBBRHostDominatedGain(t *testing.T) {
	const rate = 2e9 // bytes per second
	for _, tc := range []struct {
		name   string
		minRTT time.Duration
		enter  func(*BBR)
		bound  bool // a loss event before
		want   uint64
	}{
		{"cruise under a millisecond", 500 * time.Microsecond, (*BBR).startProbeBWCruise, false, 4_000_000},
		{"just under a millisecond", 999 * time.Microsecond, (*BBR).startProbeBWCruise, false, 7_992_000},
		{"at a millisecond", time.Millisecond, (*BBR).startProbeBWCruise, false, 4_000_000},
		{"after loss", 500 * time.Microsecond, (*BBR).startProbeBWCruise, true, 2_000_000},
		{"startup", 500 * time.Microsecond, (*BBR).enterStartup, false, 4_000_000},
		{"drain", 500 * time.Microsecond, (*BBR).enterDrain, false, 4_000_000},
		{"down", 500 * time.Microsecond, (*BBR).startProbeBWDown, false, 4_000_000},
		{"refill", 500 * time.Microsecond, (*BBR).startProbeBWRefill, false, 4_000_000},
		// UP's own gain, 2.25, is below four; its two extra packets stand.
		{"up", 500 * time.Microsecond, func(b *BBR) { b.startProbeBWUp(RateSample{}) }, false, 4_000_000 + 2*1200},
		{"up at a millisecond", time.Millisecond, func(b *BBR) { b.startProbeBWUp(RateSample{}) }, false, 4_500_000 + 2*1200},
		// ProbeRTT keeps its own gain, half the BDP.
		{"probe RTT", 500 * time.Microsecond, (*BBR).enterProbeRTT, false, 500_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testBBR()
			b.bw, b.pacingRate, b.minRTT, b.extraAcked = rate, rate, tc.minRTT, 0
			if tc.bound {
				// A loss the controller sees, not a field set by hand.
				now := time.Unix(100, 0)
				b.OnLoss(LossEvent{Now: now, Lost: []Packet{{Number: 1, Bytes: 1200, InFlight: true, SentAt: now.Add(-time.Millisecond)}}, TotalLost: 1200})
			}
			tc.enter(b)
			b.updateMaxInflight()
			// Within a few bytes: the BDP is a float product, truncated.
			if b.maxInflight+4 < tc.want || b.maxInflight > tc.want+4 {
				t.Fatal("window", b.maxInflight, "want", tc.want)
			}
		})
	}
}

// Persistent congestion restarts the model but not the path: the reset it
// makes keeps the path off the host gain.
func TestBBRHostGainOffAfterPersistentCongestion(t *testing.T) {
	b := testBBR()
	b.OnPersistentCongestion()
	b.bw, b.pacingRate, b.minRTT, b.extraAcked = 2e9, 2e9, 500*time.Microsecond, 0
	b.startProbeBWCruise()
	b.updateMaxInflight()
	if b.maxInflight+4 < 2_000_000 || b.maxInflight > 2_000_004 {
		t.Fatal("window", b.maxInflight, "want the draft's gain, 2000000")
	}
}
