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

// Ranges recorded in any order, as pipelined writes' rejections can be,
// give what a plain set of the same numbers gives.
func TestRejectedNumbersOutOfOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	for trial := range 300 {
		// Disjoint ranges over a line, some adjacent, added shuffled.
		var ranges [][2]uint64
		next := uint64(rng.IntN(3))
		for range 1 + rng.IntN(12) {
			next += uint64(rng.IntN(3)) // 0 makes it adjacent
			n := uint64(1 + rng.IntN(4))
			ranges = append(ranges, [2]uint64{next, next + n - 1})
			next += n
		}
		rng.Shuffle(len(ranges), func(i, j int) { ranges[i], ranges[j] = ranges[j], ranges[i] })
		var s rejectedNumbers
		set := map[uint64]bool{}
		for _, r := range ranges {
			s.add(r[0], r[1])
			for pn := r[0]; pn <= r[1]; pn++ {
				set[pn] = true
			}
			if s.total != len(set) {
				t.Fatal(trial, "total", s.total, "want", len(set))
			}
			for i := 1; i < len(s.ranges); i++ {
				if s.ranges[i].lo <= s.ranges[i-1].hi+1 {
					t.Fatal(trial, "ranges overlap or touch unmerged", s.ranges)
				}
			}
			for lo := range next + 2 {
				if s.contains(lo) != set[lo] {
					t.Fatal(trial, "contains", lo)
				}
				for hi := lo; hi <= next+2; hi += 3 {
					var want uint64
					for x := lo + 1; x < hi; x++ {
						if set[x] {
							want++
						}
					}
					if got := s.between(lo, hi); got != want {
						t.Fatal(trial, "between", lo, hi, got, "want", want, s.ranges)
					}
				}
			}
		}
	}
}
