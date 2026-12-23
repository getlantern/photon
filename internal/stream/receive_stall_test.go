package stream

import "testing"

// GrowthState reports the span a gap held up, once, and only if the
// application had read all it could: its own unread data isn't the network's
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
	read := func(n int) {
		t.Helper()
		if got, err := r.Read(make([]byte, n)); err != nil || got != n {
			t.Fatal(got, err)
		}
	}
	expect := func(what string, want uint64) {
		t.Helper()
		if final, got := r.GrowthState(); final || got != want {
			t.Fatalf("%s: final %t, stalled %d, want %d", what, final, got, want)
		}
	}
	push(0, 1000)
	expect("in order", 0)
	read(1000)
	push(2000, 1000)
	push(4000, 1000)
	expect("a gap still open", 0)
	push(1000, 1000)
	expect("a gap filled", 4000) // to 5000, past a second gap, from 1000
	expect("asked again", 0)
	push(3000, 1000)
	expect("a gap filled ahead of unread data", 0)
	read(4000)
	push(5000, 1000)
	expect("in order after the gaps", 0)
}
