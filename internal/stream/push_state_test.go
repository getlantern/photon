package stream

import "testing"

// PushState reports what FinalSize and Complete would right after the push,
// and stops claiming exactness once the stream was reset.
func TestPushState(t *testing.T) {
	f, _ := NewFlow(64)
	r, _ := NewReceive(f, 16, 16)
	check := func(state PushedState, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		final, known := r.FinalSize()
		if state.Final != final || state.FinalKnown != known || state.Complete != r.Complete() {
			t.Fatalf("state %+v, stream final %d %v complete %v", state, final, known, r.Complete())
		}
	}
	// Ordinary data, no FIN yet: exact, so the owner skips the relock.
	state, err := r.PushState(8, []byte("ij"), false)
	check(state, err)
	if state.FinalKnown || state.Complete || !state.Exact {
		t.Fatalf("data before any FIN: %+v", state)
	}
	r, _ = NewReceive(f, 16, 16)
	state, err = r.PushState(4, []byte("efgh"), true)
	check(state, err)
	if !state.FinalKnown || state.Final != 8 || state.Complete || !state.Exact {
		t.Fatalf("gap before the FIN: %+v", state)
	}
	state, err = r.PushState(0, []byte("abcd"), false)
	check(state, err)
	if !state.Complete || !state.Exact {
		t.Fatalf("all of it arrived: %+v", state)
	}

	g, _ := NewFlow(64)
	r, _ = NewReceive(g, 16, 16)
	if err := r.Reset(8, 1); err != nil {
		t.Fatal(err)
	}
	state, err = r.PushState(0, []byte("ab"), false)
	if err != nil {
		t.Fatal(err)
	}
	if state.Exact {
		t.Fatalf("exact after a reset: %+v", state)
	}

	// A partial reset with its reliable prefix still missing: not exact
	// before or after the gap fills.
	h, _ := NewFlow(64)
	r, _ = NewReceive(h, 16, 16)
	if err := r.ResetAt(8, 4, 1); err != nil {
		t.Fatal(err)
	}
	for _, offset := range []uint64{2, 0} {
		if state, err = r.PushState(offset, []byte("ab"), false); err != nil {
			t.Fatal(err)
		}
		if state.Exact {
			t.Fatalf("exact during a partial reset, offset %d: %+v", offset, state)
		}
	}
}
