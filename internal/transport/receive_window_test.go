package transport

import (
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

func TestReceiveWindowConsumptionPolicy(t *testing.T) {
	at := time.Unix(100, 0)
	for _, test := range []struct {
		name          string
		delay         time.Duration
		maximum, want uint64
	}{
		{"fast", 3 * time.Millisecond, 4096, 2048},
		{"boundary", 10 * time.Millisecond, 4096, 2048},
		{"slow", 11 * time.Millisecond, 4096, 1024},
		{"capped", 3 * time.Millisecond, 1500, 1500},
		{"fixed", time.Millisecond, 1024, 1024},
	} {
		t.Run(test.name, func(t *testing.T) {
			var sample receiveWindowSample
			if got := sample.consume(4096, 1024, test.maximum, 10*time.Millisecond, at); got != 1024 {
				t.Fatal("first read grew window", got)
			}
			if got := sample.consume(255, 1024, test.maximum, 10*time.Millisecond, at.Add(test.delay)); got != 1024 {
				t.Fatal("subthreshold growth", got)
			}
			if got := sample.consume(1, 1024, test.maximum, 10*time.Millisecond, at.Add(test.delay)); got != test.want {
				t.Fatal("growth decision", got, test.want)
			}
		})
	}
	var sample receiveWindowSample
	sample.consume(1, 1024, 4096, time.Millisecond, at)
	if got := sample.consume(1000, 1024, 4096, 0, at.Add(time.Millisecond)); got != 1024 || !sample.start.IsZero() {
		t.Fatal("unmeasured RTT grew window")
	}
	sample.consume(1, 1024, 4096, time.Millisecond, at)
	if got := sample.consume(1000, 1024, 4096, time.Millisecond, at.Add(-time.Millisecond)); got != 1024 || sample.consumed != 0 {
		t.Fatal("backward clock grew window")
	}
	sample = receiveWindowSample{start: at}
	if got := sample.consume(1<<30, wire.MaxVarint-1, wire.MaxVarint, time.Duration(1<<63-1), at.Add(time.Second)); got != wire.MaxVarint-1 {
		t.Fatal("huge window grew below threshold")
	}
	sample = receiveWindowSample{start: at}
	if got := sample.consume(10, 3, 5, time.Duration(1<<63-1), at.Add(time.Second)); got != 5 {
		t.Fatal("odd window or RTT overflow", got)
	}
}

// A sender that doubles its rate each round trip consumes half the window
// within two round trips only after slow ones, which must not hide the fast.
func TestReceiveWindowGrowsWithDoublingSender(t *testing.T) {
	const window, rtt = 512 << 10, 100 * time.Millisecond
	var sample receiveWindowSample
	at, total := time.Unix(100, 0), 0
	for round := 40 << 10; ; round *= 2 {
		for range 10 {
			at, total = at.Add(rtt/10), total+round/10
			if sample.consume(round/10, window, 2*window, rtt, at) > window {
				return
			}
			if total > window*2/3 {
				t.Fatal("no growth after", total, "of", window)
			}
		}
	}
}

// Reads of half a window are judged at the same rate as smaller ones: each may
// take two round trips.
func TestReceiveWindowJudgesLargeReadsByRate(t *testing.T) {
	const window, rtt = 512 << 10, 100 * time.Millisecond
	at := time.Unix(100, 0)
	for _, tc := range []struct {
		every time.Duration
		want  uint64
	}{{3 * rtt / 2, 2 * window}, {5 * rtt / 2, window}} {
		sample := receiveWindowSample{start: at}
		if got := sample.consume(window/2, window, 4*window, rtt, at.Add(tc.every)); got != tc.want {
			t.Errorf("half the window in %v: window %d, want %d", tc.every, got, tc.want)
		}
	}
}

// A burst of under half the window now and then, however quickly it is read,
// isn't a fast reader.
func TestReceiveWindowIgnoresSmallBursts(t *testing.T) {
	const window, rtt = 512 << 10, 50 * time.Millisecond
	at := time.Unix(100, 0)
	sample := receiveWindowSample{start: at}
	for range 20 {
		at = at.Add(time.Second)
		for range 10 { // 200 KiB
			at = at.Add(time.Millisecond)
			if got := sample.consume(20<<10, window, 4*window, rtt, at); got != window {
				t.Fatal("window grew to", got)
			}
		}
	}
}

func FuzzReceiveWindowConsumption(f *testing.F) {
	f.Add(uint64(1024), uint64(4096), []byte{0, 255, 255, 255, 1})
	f.Fuzz(func(t *testing.T, initial, maximum uint64, actions []byte) {
		initial = 1 + initial%wire.MaxVarint
		maximum = max(initial, maximum%wire.MaxVarint)
		if len(actions) > 512 {
			actions = actions[:512]
		}
		current := initial
		now := time.Unix(100, 0)
		var sample receiveWindowSample
		for _, a := range actions {
			now = now.Add(time.Duration(int(a)-32) * time.Millisecond)
			rtt := time.Duration(a%10) * time.Millisecond
			got := sample.consume(int(a)*1024, current, maximum, rtt, now)
			if got < current || got > maximum || got-current > current {
				t.Fatal("unbounded growth", current, maximum, got)
			}
			if rtt == 0 && got != current {
				t.Fatal("unmeasured growth")
			}
			current = got
		}
	})
}

// On a multipath connection the receive windows grow against the slowest
// path's RTT, which they must cover: a quarter of the window consumed in 75 ms is
// fast for a 100 ms path though slow for a 10 ms one.
func TestMultipathReceiveWindowsCoverSlowestPath(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	for id, rtt := range []time.Duration{10 * time.Millisecond, 100 * time.Millisecond} {
		r := &c.multipath.paths[uint64(id)].application.sent.RTT
		r.Sampled, r.Smoothed = true, rtt
	}
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	state, err := c.getStream(id)
	if err != nil {
		t.Fatal(err)
	}
	stream, connection := state.window, c.streams.window
	c.config.MaxStreamReceiveWindow, c.config.MaxConnectionReceiveWindow = 4*stream, 4*connection
	at := time.Unix(100, 0)
	if err := c.growReceiveWindows(state, 1, at); err != nil {
		t.Fatal(err)
	}
	if err := c.growReceiveWindows(state, int(max(stream, connection)), at.Add(75*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if state.window != 2*stream || c.streams.window != 2*connection {
		t.Fatal("windows did not grow", state.window, stream, c.streams.window, connection)
	}
}

// A burst held at a quarter isn't taken for a rate by what is read after it.
func TestReceiveWindowHoldsBurstPastTrickle(t *testing.T) {
	const window, rtt = 512 << 10, 50 * time.Millisecond
	at := time.Unix(100, 0)
	sample := receiveWindowSample{start: at}
	for range 20 {
		at = at.Add(time.Second)
		for range 10 { // 200 KiB in 10 ms
			at = at.Add(time.Millisecond)
			if got := sample.consume(20<<10, window, 4*window, rtt, at); got != window {
				t.Fatal("window grew to", got, "in the burst")
			}
		}
		at = at.Add(10 * time.Millisecond)
		if got := sample.consume(1, window, 4*window, rtt, at); got != window {
			t.Fatal("window grew to", got, "on one byte after the burst")
		}
	}
}

// How fast a sample was read decides whether it is a burst, not only how soon.
func TestReceiveWindowMeasuresBurstByRate(t *testing.T) {
	const window, rtt = 512 << 10, 100 * time.Millisecond
	start := time.Unix(100, 0)
	for _, tc := range []struct {
		name  string
		n     int
		after time.Duration
		want  uint64
	}{
		{"faster than a window a round trip", 200 << 10, 30 * time.Millisecond, window},
		{"slower than that", 200 << 10, 45 * time.Millisecond, 2 * window},
		{"half the window", 256 << 10, 30 * time.Millisecond, 2 * window},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sample := receiveWindowSample{start: start}
			if got := sample.consume(tc.n, window, 4*window, rtt, start.Add(tc.after)); got != tc.want {
				t.Fatalf("window %d, want %d", got, tc.want)
			}
		})
	}
}
