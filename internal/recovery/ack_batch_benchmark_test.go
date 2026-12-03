package recovery

import (
	"fmt"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// Keep the send/ACK cycle in the measurement so per-batch setup is identical.
func BenchmarkACKBatch(b *testing.B) {
	for _, batch := range []int{1, 16, 64, 256} {
		b.Run(fmt.Sprint(batch), func(b *testing.B) {
			r, _ := NewSent(1024)
			at := time.Unix(100, 0)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				first := uint64(i) * uint64(batch)
				for j := 0; j < batch; j++ {
					if err := r.OnSent(Application, Packet{Number: first + uint64(j), SentAt: at, Bytes: 1200, InFlight: true, AckEliciting: true}); err != nil {
						b.Fatal(err)
					}
				}
				f := wire.AckFrame{Ranges: []wire.AckRange{{Smallest: first, Largest: first + uint64(batch) - 1}}}
				events, err := r.OnACK(Application, f, at.Add(time.Millisecond), 0, 0, true)
				if err != nil || len(events.Acked) != batch || len(events.Lost) != 0 || r.BytesInFlight != 0 {
					b.Fatal(events, err)
				}
			}
		})
	}
}

// BenchmarkACKBatchECN is BenchmarkACKBatch's 64-packet cycle with every
// packet ECT(0)-marked and the ACK carrying ECN counts: the evidence each
// marked packet needs for ACK validation.
func BenchmarkACKBatchECN(b *testing.B) {
	r, _ := NewSent(1024)
	at := time.Unix(100, 0)
	var acked []Packet
	var ect uint64
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		first := uint64(i) * 64
		for j := 0; j < 64; j++ {
			if err := r.OnSent(Application, Packet{Number: first + uint64(j), SentAt: at, Bytes: 1200, InFlight: true, AckEliciting: true, ECN: ECT0}); err != nil {
				b.Fatal(err)
			}
		}
		ect += 64
		f := wire.AckFrame{Ranges: []wire.AckRange{{Smallest: first, Largest: first + 63}}, ECN: &[3]uint64{ect, 0, 0}}
		events, err := r.OnACKInto(acked, Application, f, at.Add(time.Millisecond), 0, 0, true)
		if err != nil || len(events.Acked) != 64 {
			b.Fatal(events, err)
		}
		acked = events.Acked
	}
}
