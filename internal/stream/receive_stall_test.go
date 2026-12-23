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
	if got := r.HeldUp(); got != 2000 {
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
