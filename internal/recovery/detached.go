package recovery

import (
	"slices"

	"github.com/getlantern/photon/internal/wire"
)

// detachedNumbers is the packet numbers of packets sent to an address other
// than the path's (Sent.Detach), as ascending ranges. A number is kept while a
// tracked packet is older; those older than every tracked packet can no
// longer sit between one and the largest acknowledged, nor, acknowledged,
// judge one.
//
// Past maxDetachedRanges the two oldest ranges become one, taking in the
// path's own packets between them. That can only put off a verdict on an
// older packet, until the path's later packets are acknowledged, where
// forgetting a range would count its numbers as the path's and could declare
// a packet lost that wasn't.
type detachedNumbers []detachedRange

type detachedRange struct{ lo, hi uint64 }

const maxDetachedRanges = 32

// add records pn, above every number recorded.
func (d *detachedNumbers) add(pn uint64) { d.addRange(pn, pn) }

// addRange records lo through hi. If they aren't above every number recorded,
// the ranges they reach back to become one with them.
func (d *detachedNumbers) addRange(lo, hi uint64) {
	s := *d
	if last := len(s) - 1; last >= 0 && lo <= s[last].hi+1 {
		s[last].lo, s[last].hi = min(s[last].lo, lo), max(s[last].hi, hi)
		for ; last > 0 && s[last].lo <= s[last-1].hi+1; last-- {
			s[last-1].lo, s[last-1].hi = min(s[last-1].lo, s[last].lo), s[last].hi
			s = s[:last]
		}
		*d = s
		return
	}
	if len(s) == maxDetachedRanges {
		s[1].lo = s[0].lo
		s = slices.Delete(s, 0, 1)
	}
	*d = append(s, detachedRange{lo, hi})
}

// removeLast takes back pn if it is the latest number recorded, and reports
// whether it was.
func (d *detachedNumbers) removeLast(pn uint64) bool {
	s := *d
	last := len(s) - 1
	if last < 0 || s[last].hi != pn {
		return false
	}
	if s[last].lo == pn {
		*d = s[:last]
	} else {
		s[last].hi--
	}
	return true
}

// forgetBelow drops the ranges wholly below pn.
func (d *detachedNumbers) forgetBelow(pn uint64) {
	i := 0
	for i < len(*d) && (*d)[i].hi < pn {
		i++
	}
	*d = slices.Delete(*d, 0, i)
}

// covering returns the range holding pn, if one does.
func (d detachedNumbers) covering(pn uint64) (detachedRange, bool) {
	for _, r := range d {
		if r.lo <= pn && pn <= r.hi {
			return r, true
		}
	}
	return detachedRange{}, false
}

func (d detachedNumbers) contains(pn uint64) bool {
	_, ok := d.covering(pn)
	return ok
}

// between counts the numbers strictly between lo and hi.
func (d detachedNumbers) between(lo, hi uint64) uint64 {
	var n uint64
	for _, r := range d {
		if from, to := max(r.lo, lo+1), min(r.hi+1, hi); from < to {
			n += to - from
		}
	}
	return n
}

// largestPathAcked is the largest number f acknowledges that may be a packet
// the path sent: not a detached number, nor one rejected and since forgotten.
func (s *packetSpace) largestPathAcked(f wire.AckFrame) (uint64, bool) {
	for _, r := range f.Ranges {
		for pn := r.Largest; ; {
			held, ok := s.detached.covering(pn)
			if !ok {
				held, ok = s.rejected.forgotten.covering(pn)
			}
			if !ok {
				return pn, true
			}
			if held.lo <= r.Smallest {
				break
			}
			pn = held.lo - 1
		}
	}
	return 0, false
}
