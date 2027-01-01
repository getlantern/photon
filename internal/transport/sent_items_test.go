package transport

import (
	"maps"
	"slices"
	"testing"
)

// FuzzSentItems checks the ring against a map: lookups, length and ordered
// iteration after every step, through gaps, spills past maxSentSpan,
// out-of-order sets, removals during iteration and clears.
func FuzzSentItems(f *testing.F) {
	f.Add([]byte{0, 1, 0, 1, 2, 0, 3, 1, 0, 2})
	f.Add([]byte{0, 0, 4, 0, 0, 2, 5, 1, 3, 0})
	f.Add([]byte{0, 1, 4, 1, 0, 1, 2, 0, 6, 0, 0, 1})
	f.Add([]byte{0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1}) // eight sets, then the clear, checked
	f.Add([]byte{0, 0, 4, 0, 0, 0, 2, 9, 2, 1, 6, 0})             // a spill, then the newest removed
	f.Fuzz(func(t *testing.T, ops []byte) {
		var ring sentItems
		model := map[uint64]*sendItem{}
		next := uint64(0)
		items := make([]*sendItem, 0, len(ops))
		for i := 0; i+1 < len(ops); i += 2 {
			op, arg := ops[i]%7, uint64(ops[i+1])
			switch op {
			case 0, 1: // set the next number, after a gap of arg%4
				next += arg % 4
				item := &sendItem{}
				items = append(items, item)
				ring.set(next, item)
				model[next] = item
				next++
			case 2: // remove a mapped number (or an unmapped one)
				if keys := slices.Sorted(maps.Keys(model)); len(keys) != 0 {
					n := keys[int(arg)%len(keys)]
					ring.remove(n)
					delete(model, n)
				} else {
					ring.remove(arg)
				}
			case 3: // remove the oldest, as ACKs mostly do
				if n, ok := ring.first(); ok {
					ring.remove(n)
					delete(model, n)
				}
			case 4: // jump far enough to spill everything older
				next += maxSentSpan + arg
			case 5: // set below the newest: out of order or a replacement
				if next != 0 {
					n := arg % next
					item := &sendItem{}
					ring.set(n, item)
					model[n] = item
				}
			case 6: // remove every other entry while iterating
				// Every key must still be visited, in order, each once.
				want := slices.Sorted(maps.Keys(model))
				var visited []uint64
				odd := false
				for n := range ring.all() {
					visited = append(visited, n)
					if odd {
						ring.remove(n)
						delete(model, n)
					}
					odd = !odd
				}
				if !slices.Equal(visited, want) {
					t.Fatalf("op %d: iterating while removing visited %v, want %v", i/2, visited, want)
				}
			}
			if arg%5 == 0 {
				ring.fit()
				if n := len(ring.slots); n > max(minSentSlots, 2*ring.span) || (ring.ringCount() == 0) != (n == 0) {
					t.Fatalf("op %d: fitted %d slots to a span of %d", i/2, n, ring.span)
				}
			}
			if i%128 == 126 { // rarely, so long runs reach compaction; checked below like any other step
				ring.clear()
				clear(model)
			}
			if ring.len() != len(model) {
				t.Fatalf("op %d: len %d, want %d", i/2, ring.len(), len(model))
			}
			want := slices.Sorted(maps.Keys(model))
			var got []uint64
			for n, item := range ring.all() {
				if model[n] != item {
					t.Fatalf("op %d: %d maps to the wrong item", i/2, n)
				}
				got = append(got, n)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("op %d: iteration %v, want %v", i/2, got, want)
			}
			for n, item := range model {
				if ring.get(n) != item {
					t.Fatalf("op %d: get(%d) lost its item", i/2, n)
				}
			}
			for _, probe := range []uint64{0, next, next + 1, next / 2} {
				if _, ok := model[probe]; !ok && ring.get(probe) != nil {
					t.Fatalf("op %d: get(%d) found an unmapped number", i/2, probe)
				}
			}
		}
		_ = items
	})
}

// BenchmarkSentItemsSpilledRemovals spills 20,000 entries into old, then
// removes all but the oldest, oldest first, so every removal is in old's
// interior with the rest after it: each must cost amortized O(1), not a
// shift of everything after it.
func BenchmarkSentItemsSpilledRemovals(b *testing.B) {
	const n = 20000
	item := &sendItem{}
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		var s sentItems
		for pn := range uint64(n) {
			s.set(pn, item)
		}
		s.set(n+maxSentSpan, item) // spills all n into old
		b.StartTimer()
		for pn := uint64(1); pn < n; pn++ {
			s.remove(pn)
		}
		if s.len() != 2 || s.get(0) != item || s.get(n+maxSentSpan) != item || s.get(1) != nil {
			b.Fatal("left", s.len(), "entries, or not the two kept")
		}
	}
}

// Removing the newest entry shrinks the ring's span to the newest left, so
// iterating doesn't scan the gap behind it.
func TestSentItemsRemovingNewestShrinksSpan(t *testing.T) {
	var s sentItems
	item := &sendItem{}
	s.set(0, item)
	s.set(32768, item)
	s.remove(32768)
	if s.span != 1 || s.len() != 1 {
		t.Fatal("span", s.span, "entries", s.len(), "after removing the newest")
	}
	if n, ok := s.after(0); ok {
		t.Fatal("after(0) found", n)
	}
}

// Interior removals from old leave tombstones that compaction drops; after
// every removal, through several compactions, every surviving mapping must
// still be found, counted and iterated in order, and no removed one.
func TestSentItemsCompactionKeepsMappings(t *testing.T) {
	const n = 1000
	var s sentItems
	model := map[uint64]*sendItem{}
	for pn := range uint64(n) {
		item := &sendItem{}
		s.set(pn, item)
		model[pn] = item
	}
	newest := &sendItem{}
	s.set(n+maxSentSpan, newest) // spills all n into old
	model[n+maxSentSpan] = newest
	compactions := 0
	// A scattered interior order: never the oldest or the newest left.
	for step := uint64(0); step < n-2; step++ {
		pn := 1 + (step*389)%(n-2)
		if _, ok := model[pn]; !ok {
			continue
		}
		dead := s.oldDead
		s.remove(pn)
		delete(model, pn)
		if s.oldDead < dead {
			compactions++
		}
		if s.len() != len(model) {
			t.Fatalf("step %d: len %d, want %d", step, s.len(), len(model))
		}
		for k, item := range model {
			if s.get(k) != item {
				t.Fatalf("step %d: lost %d", step, k)
			}
		}
		if s.get(pn) != nil {
			t.Fatalf("step %d: %d still mapped", step, pn)
		}
		var got []uint64
		for k := range s.all() {
			got = append(got, k)
		}
		if !slices.Equal(got, slices.Sorted(maps.Keys(model))) {
			t.Fatalf("step %d: iteration %v", step, got)
		}
	}
	if compactions < 2 {
		t.Fatal("compacted", compactions, "times; the test should reach it repeatedly")
	}
}

// A fitted ring has room for everything it spans, one past a power of two.
func TestSentItemsFit(t *testing.T) {
	var s sentItems
	items := make([]*sendItem, 200)
	for i := range items {
		items[i] = &sendItem{}
		s.set(uint64(i), items[i])
	}
	first := len(items) - minSentSlots - 1
	for i := range first {
		s.remove(uint64(i))
	}
	s.fit()
	if len(s.slots) != 2*minSentSlots {
		t.Fatal("slots", len(s.slots), "for", s.len())
	}
	for i := first; i < len(items); i++ {
		if s.get(uint64(i)) != items[i] {
			t.Fatal("lost", i)
		}
	}
}
