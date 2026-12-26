package recovery

import (
	"errors"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

func TestRejectMigrationProbe(t *testing.T) {
	r, _ := NewSent(2)
	now := time.Unix(100, 0)
	if err := r.OnSent(Application, Packet{SentAt: now, Bytes: 1200, AckEliciting: true, InFlight: true}); err != nil {
		t.Fatal(err)
	}
	detach := func(want uint64) {
		t.Helper()
		if number, err := r.Detach(Application); err != nil || number != want {
			t.Fatal("detached", number, err)
		}
	}
	detach(1)
	detach(2)
	if r.RejectMigrationProbe(0) || r.RejectMigrationProbe(1) || !r.RejectMigrationProbe(2) || r.RejectMigrationProbe(2) {
		t.Fatal("rejection not of the latest probe, once")
	}
	if r.BytesInFlight != 1200 || r.spaces[Application].lastEliciting != now || r.history.order.Len() != 1 {
		t.Fatal("probe left flight, PTO or history state")
	}
	ack := func(number uint64) error {
		_, err := r.OnACK(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: number, Largest: number}}}, now.Add(time.Second), 0, 0, true)
		return err
	}
	if err := ack(2); !errors.Is(err, ErrACK) {
		t.Fatal("ACK of an unsent probe accepted", err)
	}
	if err := ack(1); err != nil {
		t.Fatal("ACK of a sent probe refused", err)
	}
	detach(3)
	if !r.RejectMigrationProbe(3) {
		t.Fatal("rejection refused within capacity")
	}
	detach(4)
	if rejected := &r.spaces[Application].rejected; !r.RejectMigrationProbe(4) || rejected.total > 2 || !rejected.contains(4) {
		t.Fatal("rejection ledger not bounded")
	}
}
