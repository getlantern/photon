package recovery

import (
	"math/rand/v2"
	"slices"
	"testing"
)

// The ledger answers as a map of the same packets would, through random
// adds with gaps, removals anywhere, walks in order, growth across the
// ring's wrap and the shrink of an emptied ring.
func TestPacketLedgerMatchesAMap(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	var l packetLedger
	model := map[uint64]Packet{}
	next := uint64(0)
	spilled := 0
	for step := range 200000 {
		spilled = max(spilled, len(l.old))
		switch c := rng.IntN(100); {
		case c < 50:
			next += uint64(rng.IntN(3)) // gaps: skipped or untracked numbers
			p := Packet{Number: next, Bytes: rng.IntN(1500)}
			l.add(&p, 64)
			model[next] = p
			next++
		case c < 95 && len(model) > 0:
			// Mostly the oldest, as acknowledgments go, sometimes any.
			keys := make([]uint64, 0, len(model))
			for pn := range model {
				keys = append(keys, pn)
			}
			slices.Sort(keys)
			pn := keys[0]
			if rng.IntN(3) == 0 {
				pn = keys[rng.IntN(len(keys))]
			}
			l.remove(pn)
			delete(model, pn)
		case c >= 99:
			for pn := range model {
				l.remove(pn)
				delete(model, pn)
			}
		}
		if l.len() != len(model) {
			t.Fatal(step, "len", l.len(), "want", len(model))
		}
		if step%97 != 0 {
			continue
		}
		var walked []uint64
		for pn, ok := l.first(); ok; pn, ok = l.after(pn) {
			p, tracked := l.packet(pn)
			if want, ok := model[pn]; !tracked || !ok || p != want {
				t.Fatal(step, "packet", pn, "tracked", tracked, "in the model", ok)
			}
			walked = append(walked, pn)
		}
		keys := make([]uint64, 0, len(model))
		for pn := range model {
			keys = append(keys, pn)
		}
		slices.Sort(keys)
		if !slices.Equal(walked, keys) {
			t.Fatal(step, "walk", walked, "want", keys)
		}
		for range 5 {
			pn := uint64(rng.IntN(int(next) + 3))
			if _, tracked := l.packet(pn); tracked != hasKey(model, pn) {
				t.Fatal(step, "lookup", pn)
			}
		}
	}
	if spilled == 0 {
		t.Fatal("the ring never spilled a lingering packet")
	}
	if len(model) == 0 && len(l.slots) > idleLedgerSlots {
		t.Fatal("an empty ledger kept", len(l.slots), "slots")
	}
}

func hasKey(m map[uint64]Packet, k uint64) bool { _, ok := m[k]; return ok }

// An emptied ledger lets go of a large ring, and keeps a small one.
func TestPacketLedgerShrinksWhenEmpty(t *testing.T) {
	var l packetLedger
	for pn := range uint64(5000) {
		l.add(&Packet{Number: pn}, 1<<20)
	}
	for pn := range uint64(5000) {
		l.remove(pn)
	}
	if l.slots != nil {
		t.Fatal("an emptied ledger kept", len(l.slots), "slots")
	}
	l.add(&Packet{Number: 9000}, 1<<20)
	l.remove(9000)
	if len(l.slots) != minLedgerSlots {
		t.Fatal("a small emptied ring wasn't kept:", len(l.slots))
	}
}

// Draining a spill oldest first, as acknowledgments and loss detection do,
// advances past each packet rather than shifting the rest down.
func TestPacketLedgerDrainsASpillInPlace(t *testing.T) {
	var l packetLedger
	for pn := range uint64(100) {
		l.add(&Packet{Number: pn * 10}, 16) // far apart: each spills the last
	}
	if len(l.old) < 90 {
		t.Fatal("expected a long spill, got", len(l.old))
	}
	for len(l.old) > 1 {
		second := &l.old[1]
		l.remove(l.old[0].packet.Number)
		if &l.old[0] != second {
			t.Fatal("removing the oldest spilled packet moved the rest")
		}
	}
}
