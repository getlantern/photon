package recovery

import (
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// walkDetect is detect's original walk, without its removal: whether a run
// of losses spans more than duration.
func walkDetect(h *congestionHistory, duration time.Duration) bool {
	var first, previous time.Time
	for e := h.order.Front(); e != nil; e = e.Next() {
		if e.state != 1 || !e.sampled || (!previous.IsZero() && e.sent.Before(previous)) {
			first = time.Time{}
		}
		previous = e.sent
		if e.state != 1 || !e.sampled || !e.eliciting {
			continue
		}
		if first.IsZero() {
			first = e.sent
			continue
		}
		if e.sent.Sub(first) > duration {
			return true
		}
	}
	return false
}

// checkRuns requires every run of losses to have its ends linked to each
// other, and maxSpan to bound its span.
func checkRuns(t *testing.T, h *congestionHistory, step int) {
	t.Helper()
	for e := h.order.Front(); e != nil; e = e.Next() {
		if !member(e) || member(e.prev) {
			continue
		}
		first, last := bounds(e)
		if first.run != last || last.run != first {
			t.Fatalf("step %d: run %d..%d not linked", step, first.id.number, last.id.number)
		}
		if span := last.sent.Sub(first.sent); !h.regressed && span > h.maxSpan {
			t.Fatalf("step %d: run spans %v, beyond maxSpan %v", step, span, h.maxSpan)
		}
	}
}

// FuzzCongestionHistoryRuns drives a history through sends, losses, ACKs,
// late ACKs, resolutions, removals from anywhere, discards and detects,
// checking the run summaries after every step and detect's answer against
// the original walk's.
func FuzzCongestionHistoryRuns(f *testing.F) {
	f.Add([]byte{0, 1, 0, 1, 0, 1, 1, 0, 1, 1, 6, 20})
	f.Add([]byte{0, 3, 0, 3, 0, 3, 0, 3, 1, 0, 1, 2, 4, 1, 1, 1, 6, 1, 5, 0, 6, 0})
	f.Add([]byte{0, 3, 0, 3, 0, 3, 1, 0, 1, 1, 1, 2, 3, 1, 6, 2, 2, 0, 7, 2, 6, 0})
	f.Fuzz(func(t *testing.T, ops []byte) {
		h := &congestionHistory{capacity: 24}
		base := time.Unix(100, 0)
		var next [3]uint64
		at := base
		pick := func(arg byte, want func(*congestionRecord) bool) *congestionRecord {
			var all []*congestionRecord
			for e := h.order.Front(); e != nil; e = e.Next() {
				if want(e) {
					all = append(all, e)
				}
			}
			if len(all) == 0 {
				return nil
			}
			return all[int(arg)%len(all)]
		}
		for i := 0; i+1 < len(ops); i += 2 {
			op, arg := ops[i]%8, ops[i+1]
			switch op {
			case 0: // send, sampled unless arg says otherwise
				space := Space(arg/64) % 3
				at = at.Add(time.Duration(1+arg%7) * time.Millisecond)
				h.sent(space, &Packet{Number: next[space], SentAt: at, AckEliciting: arg%5 != 0, Bytes: 1200}, arg%11 != 0)
				next[space]++
			case 1: // declare an unresolved record lost
				if e := pick(arg, func(e *congestionRecord) bool { return e.state == 0 }); e != nil {
					h.lost(e.id.space, []Packet{{Number: e.id.number}})
				}
			case 2: // acknowledge an unresolved record
				if e := pick(arg, func(e *congestionRecord) bool { return e.state == 0 }); e != nil {
					h.ack(e.id.space, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: e.id.number, Largest: e.id.number}}}, []Packet{{Number: e.id.number}})
				}
			case 3: // a late ACK of a lost record
				if e := pick(arg, func(e *congestionRecord) bool { return e.state == 1 }); e != nil {
					h.ack(e.id.space, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: e.id.number, Largest: e.id.number}}}, nil)
				}
			case 4: // resolve an unresolved record
				if e := pick(arg, func(e *congestionRecord) bool { return e.state == 0 }); e != nil {
					h.resolve(e.id.space, e.id.number)
				}
			case 5: // remove any record, as a rollback or rejection does
				if e := pick(arg, func(*congestionRecord) bool { return true }); e != nil {
					h.forget(e)
				}
			case 6: // detect, checked against the original walk
				duration := time.Duration(arg%40) * time.Millisecond
				want := walkDetect(h, duration)
				if got := h.detect(duration); got != want {
					t.Fatalf("op %d: detect(%v) = %t, the walk says %t", i/2, duration, got, want)
				}
			case 7: // discard a space, or once in a while send with a clock regression
				if arg%9 == 0 {
					space := Space(arg/64) % 3
					h.sent(space, &Packet{Number: next[space], SentAt: at.Add(-5 * time.Millisecond), AckEliciting: true, Bytes: 1200}, true)
					next[space]++
				} else {
					h.discard(Space(arg % 3))
				}
			}
			checkRuns(t, h, i/2)
		}
	})
}

// BenchmarkPersistentDetectPinnedFront is a long transfer whose history
// front is an old lost record: the newest-loss shortcut fails on every
// later loss, so each detect walked the whole history, up to six times the
// ledger. Each iteration sends ten packets and declares one lost.
func BenchmarkPersistentDetectPinnedFront(b *testing.B) {
	const capacity = 6 * 16384
	h := &congestionHistory{capacity: capacity}
	at := time.Unix(100, 0)
	var pn uint64
	send := func() {
		at = at.Add(10 * time.Microsecond)
		h.sent(Application, &Packet{Number: pn, SentAt: at, AckEliciting: true, Bytes: 1200}, true)
		pn++
	}
	send()
	h.lost(Application, []Packet{{Number: 0}}) // pinned at the front
	for h.order.Len() < capacity-100 {
		send()
		h.ack(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn - 1, Largest: pn - 1}}}, []Packet{{Number: pn - 1}})
	}
	duration := 30 * time.Millisecond
	acked := make([]Packet, 9) // the nine packets each iteration acknowledges
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for range 10 {
			send()
		}
		h.lost(Application, []Packet{{Number: pn - 1}})
		h.detect(duration)
		for j := range acked {
			acked[j] = Packet{Number: pn - 10 + uint64(j)}
		}
		h.ack(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn - 10, Largest: pn - 2}}}, acked)
	}
}

// BenchmarkLateACKLongRun recovers a run of 10,000 losses with one
// cumulative late ACK, which visits them oldest first: each split must be
// O(1), not a rescan of the rest of the run.
func BenchmarkLateACKLongRun(b *testing.B) {
	const n = 10000
	at := time.Unix(100, 0)
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		h := &congestionHistory{capacity: 4 * n}
		lost := make([]Packet, n)
		for pn := range uint64(n) {
			at = at.Add(time.Microsecond)
			h.sent(Application, &Packet{Number: pn, SentAt: at, AckEliciting: true, Bytes: 1200}, true)
			lost[pn] = Packet{Number: pn}
		}
		h.lost(Application, lost)
		b.StartTimer()
		h.ack(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 0, Largest: n - 1}}}, nil)
	}
}
