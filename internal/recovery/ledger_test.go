package recovery

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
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
		if rng.IntN(20) == 0 {
			l.fit()
			if n := len(l.slots); n > max(minLedgerSlots, 2*l.span) || (l.ringCount() == 0) != (n == 0) {
				t.Fatal(step, "fitted", n, "slots to a span of", l.span)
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

// A discarded space keeps no ring: an idle connection would otherwise hold its
// Initial and Handshake ones for life. Discarded early, for rejected 0-RTT, the
// application space still tracks what it sends next.
func TestDiscardDropsLedgerRing(t *testing.T) {
	r, err := NewSent(64)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(100, 0)
	for _, space := range []Space{Initial, Handshake, Application} {
		for pn := range uint64(6) {
			if err := r.OnSent(space, Packet{Number: pn, SentAt: at, Bytes: 1200, AckEliciting: true, InFlight: true}); err != nil {
				t.Fatal(err)
			}
		}
		r.Discard(space)
		if l := &r.spaces[space].ledger; l.slots != nil || l.old != nil || l.len() != 0 {
			t.Fatalf("space %d keeps %d slots", space, len(l.slots))
		}
	}
	if err := r.OnSent(Application, Packet{Number: 6, SentAt: at, Bytes: 1200, AckEliciting: true, InFlight: true}); err != nil {
		t.Fatal(err)
	}
	if sent, ok := r.SentAt(Application, 6); !ok || !sent.Equal(at) {
		t.Fatal("not tracked after the discard")
	}
}

// The history's ring finds the same records after it is fitted to them.
func TestRecordRingFit(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	var r recordRing
	model := map[uint64]*congestionRecord{}
	oldest, next := uint64(0), uint64(0)
	for step := range 20000 {
		if c := rng.IntN(100); c < 50 {
			next += uint64(rng.IntN(3))
			e := &congestionRecord{}
			r.add(next, e)
			model[next] = e
			next++
		} else {
			for range 1 + c/95*50 { // the oldest, now and then a run of them
				for oldest < next && model[oldest] == nil {
					oldest++
				}
				r.remove(oldest)
				delete(model, oldest)
			}
		}
		if rng.IntN(10) == 0 {
			r.fit()
			if n := len(r.slots); n > max(minLedgerSlots, 2*r.span) || (r.count == 0) != (n == 0) {
				t.Fatal(step, "fitted", n, "slots to a span of", r.span)
			}
		}
		if r.count != len(model) {
			t.Fatal(step, "count", r.count, "want", len(model))
		}
		for pn, e := range model {
			if r.get(pn) != e {
				t.Fatal(step, "lost record", pn)
			}
		}
	}
}

// ReleaseSpare keeps every packet, and drops the rings and records nothing uses.
func TestReleaseSpare(t *testing.T) {
	r, err := NewSent(1000)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(100, 0)
	for pn := range uint64(600) {
		if err := r.OnSent(Application, Packet{Number: pn, SentAt: at, Bytes: 1200, AckEliciting: true, InFlight: true}); err != nil {
			t.Fatal(err)
		}
	}
	ack := func(last uint64) {
		t.Helper()
		if _, err := r.OnACK(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 0, Largest: last}}}, at.Add(time.Millisecond), 0, 0, true); err != nil {
			t.Fatal(err)
		}
	}
	ack(597)
	r.ReleaseSpare()
	s := &r.spaces[Application]
	if s.ledger.len() != 2 || len(s.ledger.slots) != minLedgerSlots || r.BytesInFlight != 2400 || r.history.free != nil {
		t.Fatal("packets", s.ledger.len(), "slots", len(s.ledger.slots), "in flight", r.BytesInFlight)
	}
	ack(599)
	r.ReleaseSpare()
	if s.ledger.slots != nil || r.history.index[Application].slots != nil || r.BytesInFlight != 0 {
		t.Fatal("slots", len(s.ledger.slots), len(r.history.index[Application].slots), "in flight", r.BytesInFlight)
	}
}

// A late ACK leaves a run's interior record pointing at the run's old first
// record. Once that is recycled, it mustn't keep the others recycled alive.
func TestReleaseSpareUnlinksRecycled(t *testing.T) {
	r, err := NewSent(1000)
	if err != nil {
		t.Fatal(err)
	}
	h := &r.history
	var packets []Packet
	for pn := range uint64(20) {
		packets = append(packets, Packet{Number: pn, SentAt: time.Unix(100, int64(pn)), Bytes: 1200, AckEliciting: true})
		h.sent(Application, &packets[pn], true)
	}
	h.ack(Application, wire.AckFrame{Ranges: []wire.AckRange{{Largest: 9}}}, packets[:10])
	h.lost(Application, packets[10:14])
	h.ack(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 10, Largest: 10}}}, nil)
	stale := h.lookup(transmissionID{Application, 12}).run
	if stale == nil || stale != h.free || stale.next == nil {
		t.Fatal("no stale pointer into the recycled records")
	}
	r.ReleaseSpare()
	if h.free != nil || stale.next != nil {
		t.Fatal("recycled records still reachable")
	}
}
