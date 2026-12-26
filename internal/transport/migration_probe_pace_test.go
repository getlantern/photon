package transport

import (
	"testing"
	"time"
)

// A change of round trip neither gives back a spent burst nor takes any of an
// unspent one: what is owed is packets, whatever each now takes.
func TestProbePaceKeepsDebtAcrossRTTChange(t *testing.T) {
	const ms = time.Millisecond
	for _, tc := range []struct{ before, after time.Duration }{
		{10 * ms, 333 * ms}, {100 * ms, 200 * ms}, {200 * ms, 20 * ms}, {50 * ms, 50 * ms}, {10 * time.Second, 20 * time.Second},
	} {
		for spent := 0; spent <= probePaceBurst; spent++ {
			now := time.Unix(100, 0)
			var p probePace
			for i := range spent {
				if d := p.delay(now, tc.before); d != 0 {
					t.Fatal(tc, "packet", i, "waits", d)
				}
				p.sent(now, tc.before)
			}
			left := 0
			for ; left <= 2*probePaceBurst && p.delay(now, tc.after) == 0; left++ {
				p.sent(now, tc.after)
			}
			if left != probePaceBurst-spent {
				t.Fatal(tc, "after", spent, "sent, let", left, "more go at once")
			}
			// The next goes one step later, at the new round trip.
			step := probePaceStep(tc.after)
			d := p.delay(now, tc.after)
			if d < step || d > step+time.Microsecond {
				t.Fatal(tc, "waits", d, "want", step)
			}
			if again := p.delay(now.Add(d), tc.after); again != 0 {
				t.Fatal(tc, "still waits", again)
			}
		}
	}
}
