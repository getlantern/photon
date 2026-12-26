package recovery

import (
	"slices"
	"sort"

	"github.com/getlantern/photon/internal/wire"
)

// rejectedNumbers is the set of a space's locally rejected packet numbers.
// A rejection only ever cancels the space's latest packets, so numbers
// arrive in ascending order and the set is a list of ascending ranges, each
// with a running count. That makes the two questions recovery asks of it,
// whether an ACK names a rejected number and how many lie between two
// packets, logarithmic in the number of rejections rather than linear: the
// set can hold a ledger's worth of numbers.
type rejectedNumbers struct {
	ranges []rejectedRange
	total  int
	// forgotten is the numbers makeRoom took out of ranges while a tracked
	// packet is older. An ACK may name them, but they still count for nothing
	// between two packets. Past its bound its oldest ranges become one, as
	// for detached numbers, which only puts off a verdict of loss.
	forgotten detachedNumbers
}

// rejectedRange is the rejected numbers lo through hi, preceded by before
// numbers in earlier ranges.
type rejectedRange struct {
	lo, hi uint64
	before int
}

// add records lo through hi, none of which may be in the set already.
// Numbers usually arrive above every one recorded, a rejection cancelling
// the space's latest packets, which appends; a pipelined write's rejection
// can come after newer packets (docs/PIPELINED_SENDS.md), which inserts.
func (s *rejectedNumbers) add(lo, hi uint64) {
	n := int(hi - lo + 1)
	last := len(s.ranges) - 1
	if last < 0 || lo > s.ranges[last].hi {
		if last >= 0 && s.ranges[last].hi+1 == lo {
			s.ranges[last].hi = hi
		} else {
			s.ranges = append(s.ranges, rejectedRange{lo: lo, hi: hi, before: s.total})
		}
		s.total += n
		return
	}
	i := s.first(lo) // the first range ending at or above lo, so after hi
	s.ranges = slices.Insert(s.ranges, i, rejectedRange{lo: lo, hi: hi})
	// Merge with the neighbours it touches, then recount from it on.
	if i+1 < len(s.ranges) && hi+1 == s.ranges[i+1].lo {
		s.ranges[i].hi = s.ranges[i+1].hi
		s.ranges = slices.Delete(s.ranges, i+1, i+2)
	}
	if i > 0 && s.ranges[i-1].hi+1 == s.ranges[i].lo {
		s.ranges[i-1].hi = s.ranges[i].hi
		s.ranges = slices.Delete(s.ranges, i, i+1)
		i--
	}
	s.total += n
	before := 0
	if i > 0 {
		before = s.ranges[i-1].before + int(s.ranges[i-1].hi-s.ranges[i-1].lo+1)
	}
	for j := i; j < len(s.ranges); j++ {
		s.ranges[j].before = before
		before += int(s.ranges[j].hi - s.ranges[j].lo + 1)
	}
}

// makeRoom makes sure n more numbers fit in limit, forgetting the oldest
// ranges, at least a quarter of limit at a time, if they don't. An ACK for a
// forgotten number passes as a late one for a packet long gone, as for the
// oldest skipped numbers, but no loss is judged by one (forgotten). It reports
// false if n alone exceeds limit.
func (s *rejectedNumbers) makeRoom(n, limit int) bool {
	if n > limit {
		return false
	}
	if s.total+n <= limit {
		return true
	}
	need, gone, i := max(s.total+n-limit, limit/4), 0, 0
	for ; i < len(s.ranges) && gone < need; i++ {
		r := &s.ranges[i]
		size := int(r.hi - r.lo + 1)
		if left := need - gone; size > left {
			// Part of a long range is enough.
			s.forgotten.addRange(r.lo, r.lo+uint64(left)-1)
			r.lo += uint64(left)
			r.before += left
			gone += left
			break
		}
		s.forgotten.addRange(r.lo, r.hi)
		gone += size
	}
	s.ranges = slices.Delete(s.ranges, 0, i)
	for j := range s.ranges {
		s.ranges[j].before -= gone
	}
	s.total -= gone
	return true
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
	if hi <= lo+1 {
		return 0
	}
	n := s.forgotten.between(lo, hi)
	if s.total != 0 {
		n += uint64(s.below(hi) - s.below(lo+1))
	}
	return n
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

// makeRejectionRoom makes sure n more rejected numbers fit in limit (makeRoom),
// and lets go of forgotten ones older than every tracked packet.
func (s *packetSpace) makeRejectionRoom(n, limit int) bool {
	if !s.rejected.makeRoom(n, limit) {
		return false
	}
	if len(s.rejected.forgotten) != 0 {
		if oldest, ok := s.ledger.first(); ok {
			s.rejected.forgotten.forgetBelow(oldest)
		} else {
			s.rejected.forgotten = nil
		}
	}
	return true
}
