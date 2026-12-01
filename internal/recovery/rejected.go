package recovery

import (
	"sort"

	"github.com/getlantern/photon/internal/wire"
)

// rejectedNumbers is the set of a space's locally rejected packet numbers.
// A rejection only ever cancels the space's latest packets, so numbers
// arrive in ascending order and the set is a list of ascending ranges, each
// with a running count. That makes the two questions recovery asks of it,
// whether an ACK names a rejected number and how many lie between two
// packets, logarithmic in the number of rejections rather than linear: the
// set is never pruned and can hold a ledger's worth of numbers.
type rejectedNumbers struct {
	ranges []rejectedRange
	total  int
}

// rejectedRange is the rejected numbers lo through hi, preceded by before
// numbers in earlier ranges.
type rejectedRange struct {
	lo, hi uint64
	before int
}

// add records lo through hi, which must all exceed every number already in
// the set.
func (s *rejectedNumbers) add(lo, hi uint64) {
	n := int(hi - lo + 1)
	if last := len(s.ranges) - 1; last >= 0 && s.ranges[last].hi+1 == lo {
		s.ranges[last].hi = hi
	} else {
		s.ranges = append(s.ranges, rejectedRange{lo: lo, hi: hi, before: s.total})
	}
	s.total += n
}

// first returns the index of the first range ending at or above pn.
func (s *rejectedNumbers) first(pn uint64) int {
	return sort.Search(len(s.ranges), func(i int) bool { return s.ranges[i].hi >= pn })
}

func (s *rejectedNumbers) contains(pn uint64) bool {
	i := s.first(pn)
	return i < len(s.ranges) && s.ranges[i].lo <= pn
}

// below counts the rejected numbers less than pn.
func (s *rejectedNumbers) below(pn uint64) int {
	i := s.first(pn)
	if i == len(s.ranges) {
		return s.total
	}
	r := s.ranges[i]
	if pn <= r.lo {
		return r.before
	}
	return r.before + int(pn-r.lo)
}

// between counts the rejected numbers strictly between lo and hi. Like
// skipped numbers, no packet carried them on the wire, so they mustn't count
// toward the packet-reordering threshold: a rejected GSO batch would
// otherwise make an older packet look lost as soon as anything after the
// batch is acknowledged.
func (s *rejectedNumbers) between(lo, hi uint64) uint64 {
	if s.total == 0 || hi <= lo+1 {
		return 0
	}
	return uint64(s.below(hi) - s.below(lo+1))
}

// acknowledgedBy reports whether f acknowledges any rejected number.
func (s *rejectedNumbers) acknowledgedBy(f wire.AckFrame) bool {
	if s.total == 0 {
		return false
	}
	for _, r := range f.Ranges {
		if i := s.first(r.Smallest); i < len(s.ranges) && s.ranges[i].lo <= r.Largest {
			return true
		}
	}
	return false
}
