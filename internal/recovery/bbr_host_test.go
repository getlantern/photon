package recovery

import (
	"testing"
	"time"
)

// A path under a millisecond, where the hosts' own processing is most of the
// round trip, gets a window gain of four; one of a millisecond or more keeps
// two, and ProbeRTT keeps its own target.
func TestBBRHostDominatedGain(t *testing.T) {
	const rate = 400e6 // bytes per second
	for _, tc := range []struct {
		name   string
		minRTT time.Duration
		state  bbrState
		gain   float64
	}{
		{"loopback", 200 * time.Microsecond, bbrProbeBWCruise, bbrHostCwndGain},
		{"at the threshold", time.Millisecond, bbrProbeBWCruise, bbrDefaultCwndGain},
		{"WAN", 40 * time.Millisecond, bbrProbeBWCruise, bbrDefaultCwndGain},
		{"loopback in ProbeRTT", 200 * time.Microsecond, bbrProbeRTT, bbrDefaultCwndGain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testBBR()
			b.bw, b.pacingRate, b.minRTT, b.cwndGain, b.extraAcked = rate, rate, tc.minRTT, bbrDefaultCwndGain, 0
			b.state = tc.state
			b.updateMaxInflight()
			want := b.quantizationBudget(uint64(tc.gain * rate * tc.minRTT.Seconds()))
			if b.maxInflight != want {
				t.Fatal("window", b.maxInflight, "want", want, "gain", tc.gain)
			}
		})
	}
}
