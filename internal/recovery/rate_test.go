package recovery

import (
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// rateFlight sends n in-flight packets of size bytes, gap apart from start,
// numbered from the space's next packet number.
func rateFlight(t *testing.T, r *Sent, start time.Time, n, size int, gap time.Duration) (first, last uint64) {
	t.Helper()
	first = r.spaces[Application].next
	for i := range n {
		p := Packet{Number: first + uint64(i), SentAt: start.Add(time.Duration(i) * gap), Bytes: size, AckEliciting: true, InFlight: true}
		if err := r.OnSent(Application, p); err != nil {
			t.Fatal(err)
		}
	}
	return first, first + uint64(n) - 1
}

func rateACK(t *testing.T, r *Sent, smallest, largest uint64, at time.Time) Events {
	t.Helper()
	events, err := r.OnACK(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: smallest, Largest: largest}}}, at, 0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	return events
}

// A flight's acknowledgment measures the data it delivered over the longer of
// its send and acknowledgment intervals, and a flight started after the path
// went idle measures from its own start.
func TestDeliveryRateSample(t *testing.T) {
	r, _ := NewSent(64)
	start := time.Unix(100, 0)
	first, last := rateFlight(t, r, start, 10, 1200, time.Millisecond)
	rs := rateACK(t, r, first, last, start.Add(50*time.Millisecond)).Rate
	if !rs.Valid || rs.Delivered != 12000 || rs.Interval != 50*time.Millisecond || rs.Rate != 240000 {
		t.Fatalf("first flight %+v, want 12000 bytes over 50ms, 240000 B/s", rs)
	}
	if rs.RTT != 41*time.Millisecond || rs.InFlight != 12000 || rs.AppLimited || rs.TotalDelivered != 12000 {
		t.Fatalf("first flight %+v", rs)
	}
	// The path is idle again, so the next flight starts its own interval.
	next := start.Add(60 * time.Millisecond)
	first, last = rateFlight(t, r, next, 5, 1200, 2*time.Millisecond)
	rs = rateACK(t, r, first, last, next.Add(48*time.Millisecond)).Rate
	if !rs.Valid || rs.Delivered != 6000 || rs.Interval != 48*time.Millisecond || rs.Rate != 125000 || rs.TotalDelivered != 18000 {
		t.Fatalf("second flight %+v, want 6000 bytes over 48ms", rs)
	}
}

// Packets sent after the sender ran out of data are flagged application
// limited until the flight in progress then has been delivered.
func TestDeliveryRateAppLimited(t *testing.T) {
	r, _ := NewSent(64)
	start := time.Unix(100, 0)
	first, last := rateFlight(t, r, start, 4, 1200, time.Millisecond)
	r.MarkAppLimited()
	limitedFirst, limitedLast := rateFlight(t, r, start.Add(10*time.Millisecond), 2, 1200, time.Millisecond)
	if rs := rateACK(t, r, first, last, start.Add(50*time.Millisecond)).Rate; rs.AppLimited {
		t.Fatal("packets sent before the mark sampled as app limited")
	}
	if rs := rateACK(t, r, limitedFirst, limitedLast, start.Add(60*time.Millisecond)).Rate; !rs.AppLimited {
		t.Fatal("packets sent after the mark not sampled as app limited")
	}
	// The marked flight is now delivered, so later packets are not limited.
	after := start.Add(70 * time.Millisecond)
	first, last = rateFlight(t, r, after, 2, 1200, time.Millisecond)
	if rs := rateACK(t, r, first, last, after.Add(50*time.Millisecond)).Rate; rs.AppLimited {
		t.Fatal("app-limited phase outlived the flight it marked")
	}
}

// A sample whose interval is shorter than the minimum RTT, as ACK
// compression can produce, is not valid.
func TestDeliveryRateRejectsShortInterval(t *testing.T) {
	now := time.Unix(100, 0)
	d := deliveryRate{delivered: 2400, deliveredAt: now}
	p := Packet{SentAt: now.Add(-10 * time.Millisecond), Bytes: 1200, InFlight: true,
		Delivery: DeliveryState{Delivered: 1200, DeliveredAt: now.Add(-10 * time.Millisecond), FirstSentAt: now.Add(-15 * time.Millisecond)}}
	s := rateSampler{newest: &p, have: true, sendElapsed: 5 * time.Millisecond}
	if rs := d.sample(&s, now, 40*time.Millisecond, true); rs.Valid || rs.Interval != 10*time.Millisecond {
		t.Fatalf("sample over %v, under the 40ms minimum RTT: %+v", rs.Interval, rs)
	}
	if rs := d.sample(&s, now, 0, false); rs.Valid {
		t.Fatal("sample valid with no RTT measured", rs)
	}
	if rs := d.sample(&s, now, 10*time.Millisecond, true); !rs.Valid || rs.Rate != 120000 {
		t.Fatalf("sample over the minimum RTT: %+v", rs)
	}
}

// Acknowledging only ACK-only packets delivers nothing and measures no rate.
func TestDeliveryRateIgnoresACKOnly(t *testing.T) {
	r, _ := NewSent(64)
	start := time.Unix(100, 0)
	ackOnly := r.spaces[Application].next
	if err := r.OnSent(Application, Packet{Number: ackOnly, SentAt: start, Bytes: 50}); err != nil {
		t.Fatal(err)
	}
	if rs := rateACK(t, r, ackOnly, ackOnly, start.Add(50*time.Millisecond)).Rate; rs.Valid || r.rate.delivered != 0 {
		t.Fatal("an ACK-only packet counted as delivered", rs)
	}
}

// An ACK that also declares packets lost reports, in its sample, the bytes it
// newly acknowledged and newly declared lost, and the loss since its newest
// packet was sent.
func TestDeliveryRateCountsLoss(t *testing.T) {
	r, _ := NewSent(64)
	start := time.Unix(100, 0)
	first, last := rateFlight(t, r, start, 5, 1200, time.Millisecond)
	// Packet first is never acknowledged; acknowledging the three after it
	// declares it lost by packet threshold. last is not acknowledged yet.
	events := rateACK(t, r, first+1, last-1, start.Add(50*time.Millisecond))
	rs := events.Rate
	if len(events.Lost) != 1 || rs.NewlyAcked != 3600 || r.LostBytes() != 1200 {
		t.Fatalf("lost %d packets, sample %+v, total lost %d", len(events.Lost), rs, r.LostBytes())
	}
	// The newest acknowledged packet was sent before the loss was declared.
	if rs.Lost != 1200 || rs.PriorDelivered != 0 {
		t.Fatalf("sample %+v, want 1200 lost since the newest packet was sent", rs)
	}
	// A packet sent after the loss doesn't count it.
	next := start.Add(60 * time.Millisecond)
	later, _ := rateFlight(t, r, next, 1, 1200, 0)
	if rs := rateACK(t, r, last, later, next.Add(50*time.Millisecond)).Rate; rs.Lost != 0 || rs.PriorDelivered != 3600 {
		t.Fatalf("sample %+v, want no loss since it was sent", rs)
	}
}

// An ACK reporting CE marks counts them, at the average size of the packets
// it newly acknowledged, as marked since the newest packet was sent and as
// newly reported; a later packet's sample counts only later marks.
func TestDeliveryRateCountsCE(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	start := time.Unix(100, 0)
	for i, size := range []int{1000, 1400} {
		if err := r.OnSent(Application, Packet{Number: uint64(i), SentAt: start, Bytes: size, AckEliciting: true, InFlight: true, ECN: ECT0}); err != nil {
			t.Fatal(err)
		}
	}
	// An ACK-only packet, not in flight, and an in-flight one sent Not-ECT
	// don't count toward the average: neither could carry a mark.
	if err := r.OnSent(Application, Packet{Number: 2, SentAt: start, Bytes: 50}); err != nil {
		t.Fatal(err)
	}
	if err := r.OnSent(Application, Packet{Number: 3, SentAt: start, Bytes: 2000, AckEliciting: true, InFlight: true}); err != nil {
		t.Fatal(err)
	}
	frame := ack(0, 3)
	frame.ECN = &[3]uint64{1, 0, 1}
	events, err := r.OnACK(Application, frame, start.Add(50*time.Millisecond), 0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if !events.ECNCongestion || events.Rate.NewCE != 1200 || events.Rate.CE != 1200 {
		t.Fatalf("congestion %t, sample %+v, want 1200 marked bytes", events.ECNCongestion, events.Rate)
	}
	next := start.Add(60 * time.Millisecond)
	if err := r.OnSent(Application, Packet{Number: 4, SentAt: next, Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0}); err != nil {
		t.Fatal(err)
	}
	frame = ack(4, 4)
	frame.ECN = &[3]uint64{2, 0, 1}
	events, err = r.OnACK(Application, frame, next.Add(50*time.Millisecond), 0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if events.Rate.NewCE != 0 || events.Rate.CE != 0 {
		t.Fatalf("sample %+v, want no marks since it was sent", events.Rate)
	}
}

// Marks beyond the in-flight packets an ACK newly acknowledges, such as on
// ACK-only packets, don't count, nor do marks on an ACK that acknowledges
// only packets not in flight.
func TestDeliveryRateCapsCE(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	start := time.Unix(100, 0)
	packets := []Packet{
		{Number: 0, Bytes: 1200, AckEliciting: true, InFlight: true},
		{Number: 1, Bytes: 50},
		{Number: 2, Bytes: 50},
		{Number: 3, Bytes: 50},
	}
	for _, p := range packets {
		p.SentAt, p.ECN = start, ECT0
		if err := r.OnSent(Application, p); err != nil {
			t.Fatal(err)
		}
	}
	// One packet arrived still ECT, which validates the path.
	frame := ack(0, 2)
	frame.ECN = &[3]uint64{1, 0, 2}
	events, err := r.OnACK(Application, frame, start.Add(50*time.Millisecond), 0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if events.Rate.NewCE != 1200 {
		t.Fatalf("sample %+v, want 2 marks capped at the one 1200-byte in-flight packet", events.Rate)
	}
	frame = ack(0, 3)
	frame.ECN = &[3]uint64{1, 0, 3}
	if events, err = r.OnACK(Application, frame, start.Add(60*time.Millisecond), 0, 0, true); err != nil {
		t.Fatal(err)
	}
	if events.Rate.NewCE != 0 || r.CEBytes() != 1200 {
		t.Fatalf("sample %+v, total %d: a mark on an ACK-only packet counted", events.Rate, r.CEBytes())
	}
}

// Marks before the path has passed ECN validation don't count, as quic-go
// has it: a path that remarks every probe CE would otherwise read as
// congested before validation fails it.
func TestDeliveryRateIgnoresCEBeforeValidation(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	start := time.Unix(100, 0)
	if err := r.OnSent(Application, Packet{Number: 0, SentAt: start, Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0}); err != nil {
		t.Fatal(err)
	}
	frame := ack(0, 0)
	frame.ECN = &[3]uint64{0, 0, 1}
	events, err := r.OnACK(Application, frame, start.Add(50*time.Millisecond), 0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if events.Rate.NewCE != 0 || r.ECNState() == ECNCapable {
		t.Fatalf("sample %+v, state %d: an unvalidated path's mark counted", events.Rate, r.ECNState())
	}
}

// Marks reported in the handshake spaces don't count: one marked datagram
// of coalesced packets would count once per space.
func TestDeliveryRateCountsOnlyApplicationCE(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	start := time.Unix(100, 0)
	send := func(space Space, pn uint64) {
		t.Helper()
		if err := r.OnSent(space, Packet{Number: pn, SentAt: start, Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0}); err != nil {
			t.Fatal(err)
		}
	}
	send(Application, 0)
	frame := ack(0, 0)
	frame.ECN = &[3]uint64{1, 0, 0}
	if _, err := r.OnACK(Application, frame, start.Add(time.Millisecond), 0, 0, true); err != nil || r.ECNState() != ECNCapable {
		t.Fatal("path not validated", err)
	}
	send(Handshake, 0)
	frame = ack(0, 0)
	frame.ECN = &[3]uint64{0, 0, 1}
	events, err := r.OnACK(Handshake, frame, start.Add(2*time.Millisecond), 0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if events.Rate.NewCE != 0 {
		t.Fatalf("sample %+v: a handshake-space mark counted", events.Rate)
	}
}

// After a path change, marks an ACK reports alongside newly acknowledged
// old-path packets are taken to be theirs, not charged to the new path.
func TestDeliveryRateLeavesOldPathCE(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	at := time.Unix(100, 0)
	send := func(pn uint64) {
		t.Helper()
		if err := r.OnSent(Application, Packet{Number: pn, SentAt: at, Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0}); err != nil {
			t.Fatal(err)
		}
	}
	send(0)
	r.ResetForPathChange()
	// Validate the new path with its own probes: one ECT report could be
	// the old packet's, two can't.
	send(1)
	send(2)
	frame := ack(1, 2)
	frame.ECN = &[3]uint64{2, 0, 0}
	if _, err := r.OnACK(Application, frame, at.Add(time.Millisecond), 0, 0, true); err != nil || r.ECNState() != ECNCapable {
		t.Fatal("new path not validated", err)
	}
	// The old packet arrives late, marked, acknowledged with a new one.
	send(3)
	frame = ack(0, 3)
	frame.ECN = &[3]uint64{3, 0, 1}
	events, err := r.OnACK(Application, frame, at.Add(2*time.Millisecond), 0, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if events.Rate.NewCE != 0 {
		t.Fatalf("sample %+v: the old path's mark was charged to the new one", events.Rate)
	}
}

// After a path change, an old packet's CE reported in counts whose ranges
// omit it isn't charged to the new path; CE beyond the old path's possible
// reports is, exactly once.
func TestDeliveryRateCEBeyondOldPathAllowance(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	at := time.Unix(100, 0)
	send := func(pn uint64) {
		t.Helper()
		if err := r.OnSent(Application, Packet{Number: pn, SentAt: at, Bytes: 1200, AckEliciting: true, InFlight: true, ECN: ECT0}); err != nil {
			t.Fatal(err)
		}
	}
	step := func(i int, lo, hi uint64, counts [3]uint64) RateSample {
		t.Helper()
		frame := ack(lo, hi)
		frame.ECN = &counts
		events, err := r.OnACK(Application, frame, at.Add(time.Duration(i)*time.Millisecond), 0, 0, true)
		if err != nil {
			t.Fatal(err)
		}
		return events.Rate
	}
	send(0)
	r.ResetForPathChange()
	send(1)
	send(2)
	if step(1, 1, 2, [3]uint64{2, 0, 0}); r.ECNState() != ECNCapable {
		t.Fatal("new path not validated")
	}
	send(3)
	// Old packet 0 marked, counted though the ranges omit it.
	if rs := step(2, 3, 3, [3]uint64{3, 0, 1}); rs.NewCE != 0 {
		t.Fatalf("sample %+v: the old packet's omitted CE was charged to the new path", rs)
	}
	send(4)
	// A mark beyond what the old path could account for.
	if rs := step(3, 4, 4, [3]uint64{3, 0, 2}); rs.NewCE != 1200 || r.CEBytes() != 1200 {
		t.Fatalf("sample %+v, total %d: want the new path's mark charged once", rs, r.CEBytes())
	}
}

// A sample carries how long the peer held the ACK, at most its max_ack_delay
// and 25 ms, and only for the application packet the delay is about.
func TestDeliveryRateACKDelay(t *testing.T) {
	const ms = time.Millisecond
	start := time.Unix(100, 0)
	maxDelay := 20 * ms
	ack := func(r *Sent, space Space, smallest, largest uint64, delay time.Duration) time.Duration {
		t.Helper()
		e, err := r.OnACK(space, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: smallest, Largest: largest}}}, start.Add(50*ms), delay, maxDelay, true)
		if err != nil {
			t.Fatal(err)
		}
		return e.Rate.ACKDelay
	}
	for _, tc := range []struct{ delay, want time.Duration }{{10 * ms, 10 * ms}, {40 * ms, 20 * ms}, {-ms, 0}} {
		r, _ := NewSent(64)
		first, last := rateFlight(t, r, start, 3, 1200, ms)
		if got := ack(r, Application, first, last, tc.delay); got != tc.want {
			t.Errorf("delay %v: %v, want %v", tc.delay, got, tc.want)
		}
	}
	maxDelay = 16 * time.Second
	r, _ := NewSent(64)
	first, last := rateFlight(t, r, start, 3, 1200, ms)
	if got := ack(r, Application, first, last, 10*time.Second); got != 25*ms {
		t.Error("a peer with a long max_ack_delay hid", got)
	}
	maxDelay = 20 * ms
	r, _ = NewSent(64)
	first, last = rateFlight(t, r, start, 3, 1200, ms)
	if err := r.OnSent(Application, Packet{Number: last + 1, Bytes: 40, SentAt: start.Add(5 * ms)}); err != nil {
		t.Fatal(err)
	}
	if got := ack(r, Application, first, last+1, 10*ms); got != 0 {
		t.Error("an ACK-only packet's delay counted for a data packet's RTT:", got)
	}
	r, _ = NewSent(64)
	first, last = rateFlight(t, r, start, 3, 1200, ms)
	ack(r, Application, last, last, 0)
	if got := ack(r, Application, first, last, 10*ms); got != 0 {
		t.Error("the largest packet was acknowledged before, but its delay counted:", got)
	}
	r, _ = NewSent(64)
	if err := r.OnSent(Handshake, Packet{Bytes: 1200, SentAt: start, AckEliciting: true, InFlight: true}); err != nil {
		t.Fatal(err)
	}
	if got := ack(r, Handshake, 0, 0, 10*ms); got != 0 {
		t.Error("a handshake ACK's delay counted:", got)
	}
}
