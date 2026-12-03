package recovery

import (
	"testing"
	"time"
)

// A history at its capacity reuses the record of each packet it drops for the
// next one sent: recording a sent packet allocates nothing.
func TestCongestionHistoryReusesRecords(t *testing.T) {
	h := congestionHistory{capacity: 8}
	now := time.Unix(100, 0)
	var pn uint64
	send := func() {
		h.sent(Application, &Packet{Number: pn, SentAt: now, Bytes: 1200, AckEliciting: true}, true)
		pn++
	}
	for range 16 { // fill past capacity, so the free list is in use
		send()
	}
	if allocs := testing.AllocsPerRun(100, send); allocs != 0 {
		t.Fatal("recording a sent packet allocated", allocs)
	}
	if h.order.Len() != 8 || indexedRecords(&h) != 8 {
		t.Fatal("history size", h.order.Len(), indexedRecords(&h))
	}
}
