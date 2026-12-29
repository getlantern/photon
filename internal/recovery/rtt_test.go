package recovery

import (
	"testing"
	"time"
)

func TestRTTEstimates(t *testing.T) {
	r := NewRTT()
	if r.PTO(false, false, 0, 0) != 999*time.Millisecond || r.LossDelay() != 374625*time.Microsecond {
		t.Fatalf("initial estimates: %+v", r)
	}
	r.Update(100*time.Millisecond, 90*time.Millisecond, 25*time.Millisecond, true)
	if r.Minimum != 100*time.Millisecond || r.Smoothed != 100*time.Millisecond || r.Variation != 50*time.Millisecond {
		t.Fatalf("first sample: %+v", r)
	}
	r.Update(140*time.Millisecond, 20*time.Millisecond, 25*time.Millisecond, true)
	if r.Minimum != 100*time.Millisecond || r.Smoothed != 102500*time.Microsecond || r.Variation != 42500*time.Microsecond {
		t.Fatalf("second sample: %+v", r)
	}
	if r.LossDelay() != 157500*time.Microsecond {
		t.Fatal(r.LossDelay())
	}
	if got := r.PTO(true, true, 25*time.Millisecond, 1); got != 595*time.Millisecond {
		t.Fatal(got)
	}
	before := r
	r.Update(-1, 0, 0, false)
	if r != before {
		t.Fatal("negative sample changed estimates")
	}
}

func TestACKDelayAdjustment(t *testing.T) {
	for _, tc := range []struct {
		name      string
		delay     time.Duration
		confirmed bool
		want      time.Duration
	}{
		{"uncapped-before-confirmation", 40 * time.Millisecond, false, 101250 * time.Microsecond},
		{"capped-after-confirmation", 40 * time.Millisecond, true, 103125 * time.Microsecond},
		{"cannot-subtract-below-minimum", 60 * time.Millisecond, false, 106250 * time.Microsecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRTT()
			r.Update(100*time.Millisecond, 0, 0, false)
			r.Update(150*time.Millisecond, tc.delay, 25*time.Millisecond, tc.confirmed)
			if r.Smoothed != tc.want {
				t.Fatalf("got %v want %v", r.Smoothed, tc.want)
			}
		})
	}
}

func TestDurationBounds(t *testing.T) {
	if DecodeACKDelay(100, 3) != 800*time.Microsecond || DecodeACKDelay(1<<62-1, 20) != maxDuration {
		t.Fatal("ACK delay decode")
	}
	r := NewRTT()
	r.Update(0, 0, 0, false)
	if r.LossDelay() != Granularity || r.PTO(false, false, 0, 0) != Granularity {
		t.Fatal("zero RTT must preserve timer granularity")
	}
	r.Update(maxDuration, 0, 0, true)
	if r.Smoothed < 0 || r.Variation < 0 || r.LossDelay() != maxDuration {
		t.Fatalf("overflow: %+v", r)
	}
	if r.PTO(true, true, maxDuration, 0) != maxDuration || r.PTO(false, false, 0, 63) != maxDuration {
		t.Fatal("PTO did not saturate")
	}
	if weighted(maxDuration, 7, maxDuration, 1) != maxDuration {
		t.Fatal("weighted overflow")
	}
}

func TestMinimumRTTAfterPersistentCongestion(t *testing.T) {
	r := NewRTT()
	r.Update(10*time.Millisecond, 0, 0, true)
	r.OnPersistentCongestion()
	before := r
	r.Update(-1, 0, 0, true)
	if r != before {
		t.Fatal("invalid sample consumed minimum refresh")
	}
	r.Update(100*time.Millisecond, 25*time.Millisecond, 25*time.Millisecond, true)
	if r.Minimum != 100*time.Millisecond || !r.Sampled || r.Smoothed != 21250*time.Microsecond {
		t.Fatalf("refresh: %+v", r)
	}
	r.Update(120*time.Millisecond, 0, 0, true)
	if r.Minimum != 100*time.Millisecond {
		t.Fatal("minimum refreshed twice")
	}
	r.Update(50*time.Millisecond, 0, 0, true)
	if r.Minimum != 50*time.Millisecond {
		t.Fatal("minimum did not decrease")
	}
}

// A path is compared by an average that leaves out a first sample higher than
// the second, for good.
func TestRTTRank(t *testing.T) {
	r := NewRTT()
	if r.Rank() != InitialRTT {
		t.Fatal("unsampled", r.Rank())
	}
	const high, real = time.Second, 50 * time.Millisecond
	r.Update(high, 0, 0, true)
	if r.Rank() != high {
		t.Fatal("one sample", r.Rank())
	}
	for n := range 100 {
		if r.Update(real, 0, 0, true); r.Rank() != real {
			t.Fatal(n, r.Rank())
		}
	}
}

// Zero is a sample too, where the clock is coarse.
func TestRTTRankZeroSample(t *testing.T) {
	r := NewRTT()
	r.Update(100*time.Millisecond, 0, 0, true)
	if r.Update(0, 0, 0, true); r.Rank() != 0 {
		t.Fatal(r.Rank())
	}
}

// Below a millisecond, the ACK delay comes off whole.
func TestRTTRankShortPaths(t *testing.T) {
	const real = 300 * time.Microsecond
	for _, delay := range []time.Duration{500 * time.Microsecond, 25 * time.Millisecond} {
		r := NewRTT()
		if r.Update(real+delay, delay, 25*time.Millisecond, true); r.Rank() != real {
			t.Fatal(delay, r.Rank())
		}
	}
}

// A low sample, first or second, doesn't outweigh higher ones after it.
func TestRTTRankFollowsHigherSamples(t *testing.T) {
	const low, high = 45 * time.Millisecond, 120 * time.Millisecond
	for _, first := range [][]time.Duration{{low}, {high, low}} {
		r := NewRTT()
		for _, sample := range first {
			r.Update(sample, 0, 0, true)
		}
		if r.Rank() != low {
			t.Fatal(first, "gave", r.Rank())
		}
		if r.Update(high, 0, 0, true); r.Rank() != low+(high-low)/8 {
			t.Fatal(first, "then a high one gave", r.Rank())
		}
		for n := range 600 { // more than a small counter holds
			before, sample := r.Rank(), []time.Duration{low, high}[n%2]
			if r.Update(sample, 0, 0, true); r.Rank() != weighted(before, 7, sample, 1) {
				t.Fatal(first, "and", n, "more went from", before, "to", r.Rank(), "on", sample)
			}
		}
	}
}

// The peer's ACK delay is taken off every sample, up to what it may be.
func TestRTTRankTakesOffACKDelay(t *testing.T) {
	const real, delay = 50 * time.Millisecond, 25 * time.Millisecond
	r := NewRTT()
	r.Update(125*time.Millisecond, delay, delay, true)
	if r.Rank() != 100*time.Millisecond {
		t.Fatal("first", r.Rank())
	}
	for range 5 {
		if r.Update(real+delay, delay, delay, true); r.Rank() != real {
			t.Fatal(r.Rank())
		}
	}
	if r.Update(real+delay, time.Second, delay, true); r.Rank() != real {
		t.Fatal("a delay over the maximum", r.Rank())
	}
	// From a peer that reports a delay it didn't make, the order still holds.
	last := time.Duration(0)
	for _, sample := range []time.Duration{Granularity / 2, 2 * time.Millisecond, 20 * time.Millisecond, delay, delay + Granularity/2, delay + 2*Granularity, real} {
		r := NewRTT()
		r.Update(sample, delay, delay, true)
		if r.Rank() <= last || r.Rank() > sample {
			t.Fatal(sample, "ranks", r.Rank(), "after", last)
		}
		last = r.Rank()
	}
}
