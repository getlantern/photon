package recovery

import (
	"testing"
	"time"
)

// A probe sent on another network path counts for neither this path's
// congestion response nor its RTT (RFC 9000 §9.4): NewReno, BBR and the
// delivery-rate loss count ignore its loss, it can't anchor persistent
// congestion, and an ACK whose largest packet it is gives no RTT sample.
func TestOffPathProbeAccounting(t *testing.T) {
	now := time.Unix(1, 0)
	probe := Packet{Number: 0, SentAt: now, Bytes: 1200, AckEliciting: true, InFlight: true, OffPath: true}

	r, _ := NewSent(8)
	if err := r.OnSent(Application, probe); err != nil {
		t.Fatal(err)
	}
	later := Packet{Number: 1, SentAt: now.Add(time.Second), Bytes: 40, AckEliciting: true, InFlight: true}
	if err := r.OnSent(Application, later); err != nil {
		t.Fatal(err)
	}
	at := now.Add(2 * time.Second)
	events, err := r.OnACK(Application, ack(1, 1), at, 0, 0, true)
	if err != nil || len(events.Lost) != 1 || !events.Lost[0].OffPath {
		t.Fatal(events, err)
	}
	if r.rate.lost != 0 {
		t.Fatal("off-path loss counted for the delivery rate", r.rate.lost)
	}
	c, _ := NewCongestion(1200)
	before := c.Window()
	c.OnLoss(LossEvent{Lost: events.Lost, Now: at})
	if c.Window() != before {
		t.Fatal("off-path loss reduced the NewReno window")
	}
	// BBR: no loss event, and in ProbeBW_UP a burst that would move an
	// ordinary path down leaves it where it is.
	b := testBBR()
	b.OnLoss(LossEvent{Lost: events.Lost, Now: at})
	if b.inRecovery || b.lossInRound || b.lossEventsInRound != 0 {
		t.Fatal("off-path loss counted as congestion by BBR")
	}
	var burst []Packet
	for i := range uint64(10) {
		burst = append(burst, Packet{Number: i, Bytes: 1200, InFlight: true, OffPath: true, Delivery: DeliveryState{InFlight: 120000}})
	}
	b = testBBR()
	b.state, b.checkProbeLoss = bbrProbeBWUp, true
	longterm := b.inflightLongterm
	b.OnLoss(LossEvent{Lost: burst, TotalLost: 12000, TotalDelivered: 50000, Now: at})
	if b.state != bbrProbeBWUp || b.inflightLongterm != longterm {
		t.Fatal("off-path losses moved BBR down", b.state, b.inflightLongterm)
	}
	// Beside one ordinary loss, 1% of what was in flight and under the 2%
	// threshold, the off-path losses still don't count.
	mixed := append(burst[:9:9], Packet{Number: 9, Bytes: 1200, InFlight: true, Delivery: DeliveryState{InFlight: 120000}})
	b = testBBR()
	b.state, b.checkProbeLoss = bbrProbeBWUp, true
	b.OnLoss(LossEvent{Lost: mixed, TotalLost: 1200, TotalDelivered: 50000, Now: at})
	if b.state != bbrProbeBWUp || b.inflightLongterm != longterm {
		t.Fatal("off-path losses counted beside an ordinary one", b.state, b.inflightLongterm)
	}

	h := congestionHistory{capacity: 8}
	var lost []Packet
	for i := range 3 {
		p := Packet{Number: uint64(i), SentAt: now.Add(time.Duration(i) * time.Second), AckEliciting: true, OffPath: true}
		lost = append(lost, p)
		h.sent(Application, &p, true)
	}
	h.lost(Application, lost)
	if h.detect(time.Second) {
		t.Fatal("off-path probes anchored persistent congestion")
	}

	// An ACK whose largest newly acknowledged packet is off-path measures
	// the other path's round trip, so it isn't sampled.
	r, _ = NewSent(8)
	if err := r.OnSent(Application, probe); err != nil {
		t.Fatal(err)
	}
	if _, err := r.OnACK(Application, ack(0, 0), now.Add(300*time.Millisecond), 0, 0, true); err != nil {
		t.Fatal(err)
	}
	if r.RTT.Sampled {
		t.Fatal("off-path probe gave an RTT sample")
	}
}
