package recovery

import (
	"testing"
	"time"
)

// The offload budget is three milliseconds at the pacing rate: it sets the
// window on a fast path with a short minimum RTT, where the host's own queues
// dominate; it stays at two packets on a slow link, however long its RTT, so
// it adds no queue there; and it leaves a WAN path's window, twice its
// bandwidth-delay product, alone.
func TestBBROffloadBudget(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rate       float64 // bytes per second, pacing and bandwidth alike
		minRTT     time.Duration
		wantBudget uint64
		wantWindow uint64
	}{
		// 400 MB/s over 100 µs: twice the BDP is 80 KB; three ms is capped at
		// three 64 KB quanta.
		{"loopback", 400e6, 100 * time.Microsecond, 3 * 64 * 1024, 3 * 64 * 1024},
		// 100 Mbit/s over 1 ms: twice the BDP is 25 KB; three ms is 37.5 KB.
		{"LAN", 100e6 / 8, time.Millisecond, 37500, 37500},
		// 1 Mbit/s over 50 ms: three ms is 375 bytes, so the budget is its
		// floor of two packets, under twice the BDP's 12.5 KB, which stands.
		{"slow link", 1e6 / 8, 50 * time.Millisecond, 2 * 1200, 12500},
		// 50 Mbit/s over 100 ms: twice the BDP, 1.25 MB, is far above three
		// ms of 19 KB.
		{"WAN", 50e6 / 8, 100 * time.Millisecond, 18750, 1250000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testBBR()
			b.bw, b.pacingRate, b.minRTT, b.cwndGain, b.extraAcked = tc.rate, tc.rate, tc.minRTT, 2, 0
			b.state = bbrProbeBWCruise
			// The budget itself, not only the window it may hide under: on
			// the slow link, three times the two-packet floor would still
			// sit below the window.
			if got := b.offloadBudget(); got != tc.wantBudget {
				t.Fatal("budget", got, "want", tc.wantBudget)
			}
			b.updateMaxInflight()
			if b.maxInflight != tc.wantWindow {
				t.Fatal("window", b.maxInflight, "want", tc.wantWindow)
			}
		})
	}
}
