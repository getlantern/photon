package transport

import (
	"cmp"
	"iter"
	"slices"
)

// sentItems maps a number space's sent packet numbers to their items. It is
// a ring indexed by packet number, as recovery's packetLedger is: numbers
// are assigned in ascending order and ACKs remove mostly from the front, so
// a map's insert, lookup and delete per packet were a deque's work. Empty
// slots are numbers removed or never mapped (skipped, ACK-only packets).
type sentItems struct {
	slots []*sendItem // length a power of two
	head  int         // slot of base
	base  uint64      // number of the oldest slot spanned
	span  int         // slots from base to the newest entry
	count int         // entries present, in the ring and in old
	// old holds, ascending, entries the ring spilled: ones that lingered so
	// long behind newer ones that keeping them in the ring would span more
	// than maxSentSpan slots. Every one is older than the ring's entries.
	// A removal leaves a tombstone (a nil item), never the first, and old
	// is compacted once they're half of it: removals in any order, as ACKs
	// and reclaimSent make them, stay amortized O(1) instead of shifting
	// the slice each time.
	old     []sentEntry
	oldDead int // tombstones in old
}

type sentEntry struct {
	number uint64
	item   *sendItem
}

// minSentSlots is the smallest ring; idleSentSlots, the largest an empty
// one keeps, so an idle connection doesn't hold a large flight's ring.
// maxSentSpan bounds the ring: twice the entries reclaimSent allows, for
// the gaps removals leave, plus a margin.
const (
	minSentSlots  = 16
	idleSentSlots = 256
	maxSentSpan   = 2*(maxSentPackets+probeHeadroom) + 4096
)

func (s *sentItems) len() int       { return s.count }
func (s *sentItems) ringCount() int { return s.count - (len(s.old) - s.oldDead) }
func (s *sentItems) slot(number uint64) **sendItem {
	return &s.slots[(s.head+int(number-s.base))&(len(s.slots)-1)]
}
func (s *sentItems) oldIndex(number uint64) (int, bool) {
	return slices.BinarySearchFunc(s.old, number, func(e sentEntry, n uint64) int { return cmp.Compare(e.number, n) })
}

// get returns number's item, or nil.
func (s *sentItems) get(number uint64) *sendItem {
	if len(s.old) != 0 && (s.ringCount() == 0 || number < s.base) {
		if i, ok := s.oldIndex(number); ok {
			return s.old[i].item
		}
		return nil
	}
	if s.ringCount() == 0 || number < s.base || number-s.base >= uint64(s.span) {
		return nil
	}
	return *s.slot(number)
}

// set maps number to item, which must not be nil. Numbers come in ascending
// order; one below the ring goes to old, and one already mapped is replaced.
func (s *sentItems) set(number uint64, item *sendItem) {
	if s.ringCount() != 0 && number < s.base {
		i, ok := s.oldIndex(number)
		if ok {
			s.reviveOld(i, item)
			return
		}
		s.old = slices.Insert(s.old, i, sentEntry{number, item})
		s.count++
		return
	}
	if s.ringCount() == 0 {
		if i, ok := s.oldIndex(number); len(s.old) != 0 && (ok || i < len(s.old)) {
			// Below or among the spilled entries: keep them in order.
			if ok {
				s.reviveOld(i, item)
			} else {
				s.old = slices.Insert(s.old, i, sentEntry{number, item})
				s.count++
			}
			return
		}
		s.head, s.base, s.span = 0, number, 0
	}
	for s.ringCount() != 0 && number-s.base >= maxSentSpan {
		s.spill()
	}
	if s.ringCount() == 0 {
		s.head, s.base, s.span = 0, number, 0
	}
	need := int(number-s.base) + 1
	if need > len(s.slots) {
		s.resize(need)
	}
	for s.span < need {
		*s.slot(s.base + uint64(s.span)) = nil
		s.span++
	}
	p := s.slot(number)
	if *p == nil {
		s.count++
	}
	*p = item
}

// fit shrinks the ring to what it spans, and drops an empty one.
func (s *sentItems) fit() {
	if s.ringCount() == 0 {
		s.slots = nil
	} else if len(s.slots) > minSentSlots && 2*s.span <= len(s.slots) {
		s.resize(s.span)
	}
}

// resize gives the ring the least room for need slots from base, at least
// its span, keeping their order.
func (s *sentItems) resize(need int) {
	size := minSentSlots
	for size < need {
		size *= 2
	}
	slots := make([]*sendItem, size)
	for i := range s.span {
		slots[i] = s.slots[(s.head+i)&(len(s.slots)-1)]
	}
	s.slots, s.head = slots, 0
}

// spill moves the ring's oldest entry to old.
func (s *sentItems) spill() {
	s.old = append(s.old, sentEntry{s.base, s.slots[s.head]})
	s.slots[s.head] = nil
	s.trim()
}

// remove unmaps number, if mapped.
func (s *sentItems) remove(number uint64) {
	if len(s.old) != 0 && (s.ringCount() == 0 || number < s.base) {
		i, ok := s.oldIndex(number)
		if !ok || s.old[i].item == nil {
			return
		}
		s.count--
		if last := len(s.old) - 1; i == last && i != 0 {
			// The newest: truncate, with any tombstones before it.
			s.old[last] = sentEntry{}
			s.old = s.old[:last]
			for n := len(s.old); n != 0 && s.old[n-1].item == nil; n-- {
				s.old = s.old[:n-1]
				s.oldDead--
			}
			return
		}
		if i != 0 {
			s.old[i].item = nil
			s.oldDead++
			if 2*s.oldDead > len(s.old) {
				s.compactOld()
			}
			return
		}
		// Oldest first, as they're usually drained: advance past it and any
		// tombstones after it rather than shift the rest.
		s.old[0] = sentEntry{}
		s.old = s.old[1:]
		for len(s.old) != 0 && s.old[0].item == nil {
			s.old = s.old[1:]
			s.oldDead--
		}
		if len(s.old) == 0 {
			s.old = nil
		}
		return
	}
	if s.ringCount() == 0 || number < s.base || number-s.base >= uint64(s.span) {
		return
	}
	p := s.slot(number)
	if *p == nil {
		return
	}
	*p = nil
	s.count--
	// Removing the newest shrinks the span back to the newest left, so
	// iteration doesn't scan the empty slots behind it.
	if number == s.base+uint64(s.span)-1 {
		for s.span > 0 && *s.slot(s.base + uint64(s.span) - 1) == nil {
			s.span--
		}
	}
	s.trim()
}

// reviveOld maps old[i]'s number to item, whether it held one or a tombstone.
func (s *sentItems) reviveOld(i int, item *sendItem) {
	if s.old[i].item == nil {
		s.oldDead--
		s.count++
	}
	s.old[i].item = item
}

// compactOld drops old's tombstones.
func (s *sentItems) compactOld() {
	live := s.old[:0]
	for _, e := range s.old {
		if e.item != nil {
			live = append(live, e)
		}
	}
	clear(s.old[len(live):])
	s.old, s.oldDead = live, 0
	if len(s.old) == 0 {
		s.old = nil
	}
}

// trim drops the empty slots at the ring's front, and lets go of a large
// ring left empty.
func (s *sentItems) trim() {
	if s.ringCount() == 0 {
		s.head, s.span = 0, 0
		if len(s.slots) > idleSentSlots {
			s.slots = nil
		}
		return
	}
	for s.slots[s.head] == nil {
		s.head = (s.head + 1) & (len(s.slots) - 1)
		s.base++
		s.span--
	}
}

// clear unmaps every number.
func (s *sentItems) clear() {
	clear(s.slots)
	if len(s.slots) > idleSentSlots {
		s.slots = nil
	}
	s.head, s.base, s.span, s.count, s.old, s.oldDead = 0, 0, 0, 0, nil, 0
}

// first returns the oldest mapped number.
func (s *sentItems) first() (uint64, bool) {
	if len(s.old) != 0 {
		return s.old[0].number, true
	}
	return s.base, s.count != 0
}

// after returns the oldest mapped number above number.
func (s *sentItems) after(number uint64) (uint64, bool) {
	if len(s.old) != 0 {
		i, _ := s.oldIndex(number + 1)
		for i < len(s.old) && s.old[i].item == nil {
			i++
		}
		if i < len(s.old) {
			return s.old[i].number, true
		}
	}
	if s.ringCount() == 0 {
		return 0, false
	}
	next := max(number+1, s.base)
	for end := s.base + uint64(s.span); next < end; next++ {
		if *s.slot(next) != nil {
			return next, true
		}
	}
	return 0, false
}

// all yields the mapped numbers and items, oldest first. The loop body may
// remove the number it was given, or any other.
func (s *sentItems) all() iter.Seq2[uint64, *sendItem] {
	return func(yield func(uint64, *sendItem) bool) {
		for n, ok := s.first(); ok; n, ok = s.after(n) {
			if item := s.get(n); item != nil && !yield(n, item) {
				return
			}
		}
	}
}
