package recovery

import (
	"math/rand/v2"
	"testing"

	"github.com/getlantern/photon/internal/wire"
)

// The range set answers every question as a plain set of the same numbers
// would, across random ascending rejections, single and batched, adjacent
// and apart.
func TestRejectedNumbersMatchesASet(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for trial := range 200 {
		var s rejectedNumbers
		set := map[uint64]bool{}
		next := uint64(rng.IntN(4))
		for range rng.IntN(20) {
			next += uint64(rng.IntN(4)) // 0 makes it adjacent to the last range
			n := uint64(1 + rng.IntN(5))
			s.add(next, next+n-1)
			for pn := next; pn < next+n; pn++ {
				set[pn] = true
			}
			next += n
		}
		if s.total != len(set) {
			t.Fatal(trial, "total", s.total, "want", len(set))
		}
		for pn := range next + 3 {
			if s.contains(pn) != set[pn] {
				t.Fatal(trial, "contains", pn, s.contains(pn))
			}
			for hi := pn; hi <= next+3; hi++ {
				var want uint64
				for x := pn + 1; x < hi; x++ {
					if set[x] {
						want++
					}
				}
				if got := s.between(pn, hi); got != want {
					t.Fatal(trial, "between", pn, hi, got, "want", want)
				}
			}
		}
		for range 50 {
			var f wire.AckFrame
			top := next + 3
			for top > 0 && len(f.Ranges) < 4 {
				largest := uint64(rng.IntN(int(top)))
				smallest := largest - uint64(rng.IntN(int(largest)+1))
				f.Ranges = append(f.Ranges, wire.AckRange{Smallest: smallest, Largest: largest})
				if smallest < 2 {
					break
				}
				top = smallest - 1
			}
			want := false
			for pn := range set {
				want = want || f.Acknowledges(pn)
			}
			if got := s.acknowledgedBy(f); got != want {
				t.Fatal(trial, "acknowledgedBy", f.Ranges, got, "want", want)
			}
		}
	}
}
