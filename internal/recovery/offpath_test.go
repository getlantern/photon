package recovery

import (
	"testing"
	"time"
)

// A probe sent on another network path counts for nothing on this one (RFC
// 9000 §9.4): not its flight, PTO, window, delivery rate or RTT, and its
// acknowledgment is no loss evidence for this path's packets. Only its number
// is kept, so ACKs of it are valid.
func TestOffPathProbeAccounting(t *testing.T) {
	now := time.Unix(1, 0)
	r, _ := NewSent(16)
	for _, p := range []Packet{{Bytes: 1200, AckEliciting: true, InFlight: true, OffPath: true}, {Bytes: 1200, InFlight: true, OffPath: true}} {
		if err := r.OnSent(Application, p); err == nil {
			t.Fatal("accepted an off-path probe in flight")
		}
	}
	c, _ := NewCongestion(1200)
	// This path's packets 0-2, then an off-path probe 3.
	for i := range uint64(3) {
		if err := r.OnSent(Application, Packet{Number: i, SentAt: now, Bytes: 1200, AckEliciting: true, InFlight: true}); err != nil {
			t.Fatal(err)
		}
	}
	s := &r.spaces[Application]
	flight, eliciting, last := r.BytesInFlight, s.eliciting, s.lastEliciting
	if err := r.OnSent(Application, Packet{Number: 3, SentAt: now.Add(time.Millisecond), Bytes: 1200, OffPath: true}); err != nil {
		t.Fatal(err)
	}
	if r.BytesInFlight != flight || s.eliciting != eliciting || !s.lastEliciting.Equal(last) {
		t.Fatal("off-path probe counted in flight or for PTO", r.BytesInFlight, flight)
	}
	// The old path is faster: the probe's ACK comes first, numbered above
	// this path's three outstanding packets.
	window := c.Window()
	events, err := r.OnACK(Application, ack(3, 3), now.Add(5*time.Millisecond), 0, 0, true)
	if err != nil || len(events.Acked) != 1 || !events.Acked[0].OffPath {
		t.Fatal(events, err)
	}
	if len(events.Lost) != 0 {
		t.Fatal("off-path ACK declared this path's packets lost", events.Lost)
	}
	c.OnACK(ACKEvent{Acked: events.Acked})
	if c.Window() != window || r.rate.delivered != 0 || r.RTT.Sampled {
		t.Fatal("off-path ACK grew the window, fed the delivery rate or sampled RTT", c.Window(), r.rate.delivered, r.RTT.Sampled)
	}
	// An ACK covering both samples nothing when its largest packet is the
	// probe, and its own packets' loss detection starts from theirs.
	r, _ = NewSent(16)
	for i := range uint64(4) {
		p := Packet{Number: i, SentAt: now, Bytes: 1200, AckEliciting: true, InFlight: true}
		if i == 3 {
			p = Packet{Number: 3, SentAt: now.Add(time.Millisecond), Bytes: 1200, OffPath: true}
		}
		if err := r.OnSent(Application, p); err != nil {
			t.Fatal(err)
		}
	}
	mixed := ack(3, 3)
	mixed.Ranges = append(mixed.Ranges, ack(0, 0).Ranges...)
	events, err = r.OnACK(Application, mixed, now.Add(300*time.Millisecond), 0, 0, true)
	if err != nil || len(events.Acked) != 2 {
		t.Fatal(events, err)
	}
	if r.RTT.Sampled {
		t.Fatal("ACK whose largest packet is off-path sampled RTT")
	}
	if len(events.Lost) != 0 {
		t.Fatal("packets after this path's largest acknowledged declared lost", events.Lost)
	}
}
