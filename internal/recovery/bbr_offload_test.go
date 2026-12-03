package recovery

import (
	"testing"
	"time"
)

// The offload budget is nine send quanta: it sets the window on a fast path
// with a short minimum RTT, where the host's own queues dominate, shrinks
// with the pacing rate on a slow link, and leaves a WAN path's window, twice
// its bandwidth-delay product, alone.
func TestBBROffloadBudget(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rate       float64 // bytes per second, pacing and bandwidth alike
		minRTT     time.Duration
		wantWindow uint64
	}{
		// 400 MB/s over 100 µs: twice the BDP is 80 KB, nine 64 KB quanta more.
		{"loopback", 400e6, 100 * time.Microsecond, 9 * 64 * 1024},
		// 10 Mbit/s over 5 ms: a quantum is two packets, so 18 of them, above
		// twice the BDP's 12.5 KB.
		{"slow link", 10e6 / 8, 5 * time.Millisecond, 18 * 1200},
		// 50 Mbit/s over 100 ms: twice the BDP, 1.25 MB, is far above nine
		// quanta of 6.25 KB.
		{"WAN", 50e6 / 8, 100 * time.Millisecond, 1250000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testBBR()
			b.bw, b.pacingRate, b.minRTT, b.cwndGain, b.extraAcked = tc.rate, tc.rate, tc.minRTT, 2, 0
			b.state = bbrProbeBWCruise
			b.updateMaxInflight()
			if b.maxInflight != tc.wantWindow {
				t.Fatal("window", b.maxInflight, "want", tc.wantWindow)
			}
		})
	}
}
