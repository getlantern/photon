package recovery

import (
	"fmt"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

func BenchmarkCongestionHistoryACK(b *testing.B) {
	h := congestionHistory{capacity: 64}
	now := time.Unix(100, 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pn := uint64(i)
		h.sent(Application, &Packet{Number: pn, SentAt: now, AckEliciting: true}, true)
		h.ack(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}, []Packet{{Number: pn}})
	}
}

// Keep a history near capacity with unresolved packets, loss callbacks and late ACKs.
// One operation adds a packet and retires old evidence under capacity pressure.
func BenchmarkCongestionHistoryOutstanding(b *testing.B) {
	for _, capacity := range []int{32, 1024} {
		b.Run(fmt.Sprint(capacity), func(b *testing.B) {
			h := congestionHistory{capacity: capacity}
			start := time.Unix(100, 0)
			send := func(pn uint64) {
				h.sent(Application, &Packet{Number: pn, SentAt: start.Add(time.Duration(pn) * time.Microsecond), AckEliciting: true}, true)
			}
			for pn := 0; pn < capacity; pn++ {
				send(uint64(pn))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				pn := uint64(i + capacity)
				send(pn)
				h.lost(Application, []Packet{{Number: pn - uint64(capacity/4)}})
				n := pn - uint64(capacity/2)
				if n%2 == 0 {
					h.ack(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: n, Largest: n}}}, []Packet{{Number: n}})
				}
				if i%64 == 0 {
					h.detect(time.Second)
				}
			}
			b.StopTimer()
			if h.order.Len() < capacity-1 || h.order.Len() > capacity {
				b.Fatalf("history drained: %d", h.order.Len())
			}
		})
	}
}

// Detection as a bulk sender meets it: thousands of packets in flight, a
// few recent losses, and no run anywhere near long enough to report.
func BenchmarkPersistentDetectInFlight(b *testing.B) {
	h := congestionHistory{capacity: 6 * 4096}
	start := time.Unix(100, 0)
	for pn := range uint64(2048) {
		h.sent(Application, &Packet{Number: pn, SentAt: start.Add(time.Duration(pn) * 5 * time.Microsecond), AckEliciting: true, InFlight: true}, true)
	}
	h.lost(Application, []Packet{{Number: 2000}, {Number: 2001}})
	b.ReportAllocs()
	for b.Loop() {
		if h.detect(30 * time.Millisecond) {
			b.Fatal("reported")
		}
	}
}
