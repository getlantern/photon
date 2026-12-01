package recovery

import (
	"testing"
	"time"
)

// A packet-number space's maps are made when it first tracks a packet: the
// spaces a connection never sends in hold none.
func TestSentMapsMadeOnFirstUse(t *testing.T) {
	r, err := NewSent(64)
	if err != nil {
		t.Fatal(err)
	}
	for i := range r.spaces {
		if r.spaces[i].ledger.slots != nil {
			t.Fatal("space", i, "maps made before use")
		}
	}
	if err := r.OnSent(Application, Packet{Number: 0, Bytes: 1200, InFlight: true, AckEliciting: true, SentAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if r.spaces[Application].ledger.slots == nil || r.spaces[Application].ledger.len() != 1 {
		t.Fatal("first packet not tracked")
	}
	if r.spaces[Initial].ledger.slots != nil {
		t.Fatal("an unused space's maps were made")
	}
}
