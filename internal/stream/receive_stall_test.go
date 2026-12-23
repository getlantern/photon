package stream

import (
	"errors"
	"testing"
)

// GrowthState reports the bytes a gap held up, once, and only if the
// application had tried to read them: data the application is slow to read isn't the network's
// doing.
func TestGrowthStateReportsOnlyNetworkStalls(t *testing.T) {
	flow, err := NewFlow(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	r, err := NewReceive(flow, 1<<16, 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	push := func(offset, n int) {
		t.Helper()
		if err := r.Push(uint64(offset), make([]byte, n), false); err != nil {
			t.Fatal(err)
		}
	}
	read := func(want int) {
		t.Helper()
		if n, err, _, _ := r.ReadWait(make([]byte, 1<<16), false); err != nil || n != want {
			t.Fatal(n, err)
		}
	}
	wait := func() {
		t.Helper()
		if _, err, _, _ := r.ReadWait(make([]byte, 1), false); !errors.Is(err, ErrWouldBlock) {
			t.Fatal(err)
		}
	}
	expect := func(what string, want uint64) {
		t.Helper()
		if final, got := r.GrowthState(); final || got != want {
			t.Fatalf("%s: final %t, stalled %d, want %d", what, final, got, want)
		}
	}
	push(1000, 500)
	push(0, 1000)
	expect("a gap filled before the application read at all", 0)
	read(1500)
	push(2500, 1000)
	push(1500, 1000)
	expect("a gap filled with no reader waiting", 0)
	read(2000)
	wait()
	push(4500, 1000)
	push(6500, 1000)
	expect("a gap still open", 0)
	if got := flow.heldUp.Load(); got != 2000 {
		t.Fatal("held up", got)
	}
	push(3500, 1000)
	expect("a gap filled", 2000) // the bytes held, not the span with its second gap
	expect("asked again", 0)
	push(5500, 1000)
	expect("a gap filled ahead of unread data", 0)
	read(4000)
	wait()
	push(7500, 1000)
	expect("in order after the gaps", 0)
}

// A peek waits for all it asked for, so a gap holds it up though some of that
// has arrived; a read is content with any.
func TestStallCountsBlockedPeek(t *testing.T) {
	for _, tc := range []struct {
		name string
		wait func(r *Receive) error
		want uint64
	}{
		{"ReadWait peek", func(r *Receive) error { _, err, _, _ := r.ReadWait(make([]byte, 200), true); return err }, 1000},
		{"Peek", func(r *Receive) error { _, err := r.Peek(make([]byte, 200)); return err }, 1000},
		{"satisfied", func(r *Receive) error {
			if _, err := r.Peek(make([]byte, 200)); !errors.Is(err, ErrWouldBlock) {
				return err
			}
			if _, err := r.Peek(make([]byte, 100)); err != nil {
				return err
			}
			return ErrWouldBlock
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flow, err := NewFlow(1 << 20)
			if err != nil {
				t.Fatal(err)
			}
			r, err := NewReceive(flow, 1<<16, 1<<16)
			if err != nil {
				t.Fatal(err)
			}
			pushZeros(t, r, 0, 100)
			pushZeros(t, r, 500, 1000)
			if err := tc.wait(r); !errors.Is(err, ErrWouldBlock) {
				t.Fatal(err)
			}
			pushZeros(t, r, 100, 400)
			if _, stalled := r.GrowthState(); stalled != tc.want {
				t.Errorf("stream stalled %d, want %d", stalled, tc.want)
			}
			if stalled := flow.TakeStalled(); stalled != tc.want {
				t.Errorf("connection stalled %d, want %d", stalled, tc.want)
			}
		})
	}
}

// The connection's count covers the bytes held up at once across its streams,
// stays until taken however many gaps have closed since, and drops a stream
// whose read gave up or whose data is gone.
func TestFlowCountsStallsAcrossStreams(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, a, b *Receive)
		held   uint64 // after the change
		want   uint64 // once the remaining gaps close
	}{
		{"both waiting", func(*testing.T, *Receive, *Receive) {}, 3000, 3000},
		{"one closed first", func(t *testing.T, a, _ *Receive) { pushZeros(t, a, 0, 500) }, 2000, 3000},
		{"one gave up", func(_ *testing.T, a, _ *Receive) { a.StopWaiting() }, 2000, 2000},
		{"one canceled", func(_ *testing.T, a, _ *Receive) { a.Cancel(errors.New("canceled")) }, 2000, 2000},
		{"one reset", func(t *testing.T, a, _ *Receive) {
			if err := a.Reset(1500, 1); err != nil {
				t.Fatal(err)
			}
		}, 2000, 2000},
		{"one partly reset", func(t *testing.T, a, _ *Receive) {
			if err := a.ResetAt(1500, 1100, 1); err != nil {
				t.Fatal(err)
			}
		}, 2600, 2600},
		{"one ended", func(_ *testing.T, a, _ *Receive) { a.End(errors.New("over")) }, 2000, 2000},
		{"one discarded", func(_ *testing.T, a, _ *Receive) { a.Discard() }, 2000, 2000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flow, err := NewFlow(1 << 20)
			if err != nil {
				t.Fatal(err)
			}
			var streams [2]*Receive
			for i := range streams {
				if streams[i], err = NewReceive(flow, 1<<16, 1<<16); err != nil {
					t.Fatal(err)
				}
				pushZeros(t, streams[i], 500, 1000*(i+1))
				// One by each kind of read.
				if i == 0 {
					_, err, _, _ = streams[i].ReadWait(make([]byte, 1), false)
				} else {
					_, err = streams[i].Read(make([]byte, 1))
				}
				if !errors.Is(err, ErrWouldBlock) {
					t.Fatal(err)
				}
			}
			tc.change(t, streams[0], streams[1])
			if got := flow.heldUp.Load(); got != tc.held {
				t.Errorf("held up %d, want %d", got, tc.held)
			}
			for _, r := range streams {
				if r.outOfOrder != 0 {
					pushZeros(t, r, 0, 500)
				}
			}
			if got := flow.heldUp.Load(); got != 0 {
				t.Errorf("held up %d with no gap left", got)
			}
			if got := flow.TakeStalled(); got != tc.want {
				t.Errorf("stalled %d, want %d", got, tc.want)
			}
			if got := flow.TakeStalled(); got != 0 {
				t.Errorf("stalled %d when asked again", got)
			}
		})
	}
}

func pushZeros(t *testing.T, r *Receive, offset, n int) {
	t.Helper()
	if err := r.Push(uint64(offset), make([]byte, n), false); err != nil {
		t.Fatal(err)
	}
}
