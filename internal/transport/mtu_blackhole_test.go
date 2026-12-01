package transport

import (
	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
	"testing"
	"time"
)

func TestMTUBlackholeRecoveryFeedback(t *testing.T) {
	for _, version := range []wire.Version{wire.Version1, wire.Version2} {
		c, _ := sendingPathPair(t, version)
		a := c.multipath.paths[1].application
		useNewReno(t, c)
		a.validation.state = PathValidated
		if err := c.startPathMTUSearch(1, 1500); err != nil {
			t.Fatal(err)
		}
		// Feed recovery metadata for larger data packets directly; this unit covers
		// the feedback path only. mtu_blackhole_packet_test.go sends real ones.
		a.mtu.confirmed = 1400
		now := time.Unix(101, 0)
		for n := uint64(0); n < 6; n++ {
			size := 1400
			if n >= 3 {
				size = 1200
			}
			if err := a.recordSent(recovery.Packet{Number: n, SentAt: now, Bytes: size, AckEliciting: true, InFlight: true}); err != nil {
				t.Fatal(err)
			}
		}
		window := a.congestion.Window()
		ack := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 3, Largest: 5}}}}
		events, err := c.multipath.receiveACK(ack, now.Add(time.Millisecond), 0, 0, false)
		if err != nil || len(events.Lost) != 3 {
			t.Fatal("recovery feedback", events, err)
		}
		if !a.mtuBlackhole.confirming || a.mtu.confirmed != 1400 {
			t.Fatal("loss feedback did not raise a suspicion")
		}
		confirmBlackhole(t, a, now.Add(time.Millisecond))
		if a.mtu.confirmed != 1200 || a.mtu.upper != 1200 || a.mtuRaiseDeadline() != now.Add(time.Millisecond+10*time.Minute) {
			t.Fatal("size fallback or cooldown missing")
		}
		if a.sent.BytesInFlight != 0 || a.congestion.Window() >= window || a.space.nextPN != 6+mtuProbeAttempts {
			t.Fatal("fallback interfered with normal recovery")
		}
		if a.observeMTUBlackhole(events.Acked, events.Lost, now.Add(time.Second)) {
			t.Fatal("stale evidence retriggered")
		}
	}
}

func TestMTUBlackholeEvidenceFilters(t *testing.T) {
	now := time.Unix(101, 0)
	packet := func(n uint64, size int, probe bool) recovery.Packet {
		return recovery.Packet{Number: n, Bytes: size, AckEliciting: true, InFlight: true, MTUProbe: probe}
	}
	fresh := func() *pathApplication {
		a := newPathApplication(recovery.NewRenoAlgorithm)
		m, _ := newMTUSearch(1500)
		m.confirmed = 1400
		a.mtu = &m
		a.space.nextPN = 30
		return a
	}
	large := []recovery.Packet{packet(0, 1400, false), packet(1, 1400, false), packet(2, 1400, false)}
	a := fresh()
	if a.observeMTUBlackhole(nil, large, now) {
		t.Fatal("loss without smaller success diagnosed MTU")
	}
	if a.observeMTUBlackhole([]recovery.Packet{packet(3, 1400, false)}, nil, now) || a.mtuBlackhole.losses != 0 {
		t.Fatal("newer large success did not invalidate failures")
	}
	if a.observeMTUBlackhole([]recovery.Packet{packet(4, 1200, false)}, large, now) {
		t.Fatal("old losses defeated newer large success")
	}
	a = fresh()
	a.observeMTUBlackhole(nil, large, now)
	if a.observeMTUBlackhole([]recovery.Packet{packet(4, 1500, true)}, nil, now) || a.mtuBlackhole.losses != 0 {
		t.Fatal("successful larger probe did not clear older failures")
	}
	a = fresh()
	probes := []recovery.Packet{packet(0, 1450, true), packet(1, 1450, true), packet(2, 1450, true)}
	if a.observeMTUBlackhole([]recovery.Packet{packet(3, 1200, false)}, probes, now) || a.mtuBlackhole.losses != 0 {
		t.Fatal("probe loss entered data failure heuristic")
	}
	a = fresh()
	if a.observeMTUBlackhole([]recovery.Packet{packet(0, 1200, false)}, []recovery.Packet{packet(1, 1400, false), packet(2, 1400, false), packet(3, 1400, false)}, now) {
		t.Fatal("older small ACK confirmed current reachability")
	}
	if a.observeMTUBlackhole([]recovery.Packet{packet(4, 1200, false)}, nil, now) || !a.mtuBlackhole.confirming {
		t.Fatal("later small ACK failed to raise a suspicion")
	}
	if !confirmBlackhole(t, a, now) {
		t.Fatal("lost confirmation probes failed to trigger conservative fallback")
	}
	a = fresh()
	a.resetMTU()
	a.mtu.confirmed = 1400
	if a.observeMTUBlackhole([]recovery.Packet{packet(4, 1200, false)}, large, now) {
		t.Fatal("old-tuple evidence survived migration")
	}
}

// confirmBlackhole loses every confirmation probe a suspicion sends, as a
// real black hole would, and reports whether the last loss fell back.
func confirmBlackhole(t *testing.T, a *pathApplication, now time.Time) bool {
	t.Helper()
	fell := false
	for i := 0; i < mtuProbeAttempts; i++ {
		size, ok := a.blackholeProbeDue()
		if !ok || size != a.mtu.confirmed {
			t.Fatal("no confirmation probe at the current size", i, size)
		}
		n := a.space.nextPN
		a.space.nextPN++
		a.mtuBlackhole.probing, a.mtuBlackhole.probe = true, n
		if _, again := a.blackholeProbeDue(); again {
			t.Fatal("a second probe while one is outstanding")
		}
		fell = a.observeMTUBlackhole(nil, []recovery.Packet{{Number: n, Bytes: size, AckEliciting: true, InFlight: true, MTUProbe: true}}, now)
		if fell != (i == mtuProbeAttempts-1) {
			t.Fatal("fallback after confirmation probe", i, fell)
		}
	}
	return fell
}

// Congestion can look like a black hole: three large packets lost, then a
// small one acknowledged. That only raises a suspicion, which an
// acknowledged confirmation probe, or any later large packet, clears
// without lowering the size.
func TestMTUBlackholeSuspicionCleared(t *testing.T) {
	now := time.Unix(101, 0)
	packet := func(n uint64, size int, probe bool) recovery.Packet {
		return recovery.Packet{Number: n, Bytes: size, AckEliciting: true, InFlight: true, MTUProbe: probe}
	}
	suspect := func() *pathApplication {
		a := newPathApplication(recovery.NewRenoAlgorithm)
		m, _ := newMTUSearch(1500)
		m.confirmed = 1400
		a.mtu = &m
		a.space.nextPN = 10
		large := []recovery.Packet{packet(1, 1400, false), packet(2, 1400, false), packet(3, 1400, false)}
		if a.observeMTUBlackhole([]recovery.Packet{packet(4, 1200, false)}, large, now) || !a.mtuBlackhole.confirming {
			t.Fatal("no suspicion")
		}
		return a
	}
	for _, tc := range []struct {
		name  string
		acked func(probe uint64) recovery.Packet
	}{
		{"probe", func(probe uint64) recovery.Packet { return packet(probe, 1400, true) }},
		{"data", func(probe uint64) recovery.Packet { return packet(probe+1, 1400, false) }},
	} {
		a := suspect()
		size, ok := a.blackholeProbeDue()
		if !ok || size != 1400 {
			t.Fatal(tc.name, "no confirmation probe")
		}
		a.mtuBlackhole.probing, a.mtuBlackhole.probe = true, 10
		// One probe lost first: a single loss confirms nothing.
		if a.observeMTUBlackhole(nil, []recovery.Packet{packet(10, 1400, true)}, now) {
			t.Fatal(tc.name, "one lost probe fell back")
		}
		a.mtuBlackhole.probing, a.mtuBlackhole.probe = true, 11
		if a.observeMTUBlackhole([]recovery.Packet{tc.acked(11)}, nil, now) {
			t.Fatal(tc.name, "fell back on success")
		}
		if a.mtuBlackhole.confirming || a.mtuBlackhole.probing || a.mtu.confirmed != 1400 || a.mtu.upper != 1500 {
			t.Fatal(tc.name, "suspicion survived a large packet getting through", a.mtuBlackhole, a.mtu.confirmed)
		}
		if _, due := a.blackholeProbeDue(); due {
			t.Fatal(tc.name, "probing continued after the suspicion cleared")
		}
	}
}

// An ACK arriving for a confirmation probe recovery already declared lost
// still shows the current size works, and clears the suspicion.
func TestMTUBlackholeLateProbeACK(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	a := c.multipath.paths[1].application
	useNewReno(t, c)
	a.validation.state = PathValidated
	if err := c.startPathMTUSearch(1, 1500); err != nil {
		t.Fatal(err)
	}
	a.mtu.confirmed = 1400
	now := time.Unix(101, 0)
	a.mtuBlackhole.confirming = true
	send := func(size int, probe bool) uint64 {
		t.Helper()
		n := a.space.nextPN
		if err := a.recordSent(recovery.Packet{Number: n, SentAt: now, Bytes: size, AckEliciting: true, InFlight: true, MTUProbe: probe}); err != nil {
			t.Fatal(err)
		}
		if probe {
			a.sentBlackholeProbe(n)
		}
		return n
	}
	first := send(1400, true)
	for i := 0; i < 3; i++ {
		send(1200, false)
	}
	// The three later small packets acknowledged: recovery declares the
	// probe lost by packet threshold.
	now = now.Add(time.Millisecond)
	ack := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: first + 1, Largest: first + 3}}}}
	events, err := c.multipath.receiveACK(ack, now, 0, 0, false)
	if err != nil || len(events.Lost) != 1 || events.Lost[0].Number != first {
		t.Fatal("probe not declared lost", events.Lost, err)
	}
	if !a.mtuBlackhole.confirming || a.mtuBlackhole.confirmLost != 1 {
		t.Fatal("lost probe not counted", a.mtuBlackhole)
	}
	send(1400, true)
	// Then its ACK arrives after all.
	now = now.Add(time.Millisecond)
	ack.AckFrame.Ranges = []wire.AckRange{{Smallest: first, Largest: first + 3}}
	if _, err := c.multipath.receiveACK(ack, now, 0, 0, false); err != nil {
		t.Fatal(err)
	}
	if a.mtuBlackhole.confirming || a.mtu.confirmed != 1400 {
		t.Fatal("a late ACK for a lost confirmation probe left the suspicion", a.mtuBlackhole)
	}
}

// A late ACK for a larger search probe, which recovery declared lost while a
// suspicion was active, confirms its size and clears the suspicion.
func TestMTUBlackholeLateSearchProbeACK(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	a := c.multipath.paths[1].application
	useNewReno(t, c)
	a.validation.state = PathValidated
	if err := c.startPathMTUSearch(1, 1500); err != nil {
		t.Fatal(err)
	}
	a.mtu.confirmed = 1400
	now := time.Unix(101, 0)
	size, ok := a.mtu.next()
	if !ok {
		t.Fatal("no search probe")
	}
	probe := a.space.nextPN
	if err := a.recordSent(recovery.Packet{Number: probe, SentAt: now, Bytes: size, AckEliciting: true, InFlight: true, MTUProbe: true}); err != nil {
		t.Fatal(err)
	}
	if err := a.mtu.sent(probe, size); err != nil {
		t.Fatal(err)
	}
	a.mtuBlackhole.confirming = true
	for i := 0; i < 3; i++ {
		if err := a.recordSent(recovery.Packet{Number: a.space.nextPN, SentAt: now, Bytes: 1200, AckEliciting: true, InFlight: true}); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(time.Millisecond)
	ack := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: probe + 1, Largest: probe + 3}}}}
	if events, err := c.multipath.receiveACK(ack, now, 0, 0, false); err != nil || len(events.Lost) != 1 {
		t.Fatal("search probe not declared lost", events.Lost, err)
	}
	if !a.mtuBlackhole.confirming {
		t.Fatal("suspicion cleared too early")
	}
	now = now.Add(time.Millisecond)
	ack.AckFrame.Ranges = []wire.AckRange{{Smallest: probe, Largest: probe + 3}}
	if _, err := c.multipath.receiveACK(ack, now, 0, 0, false); err != nil {
		t.Fatal(err)
	}
	if a.mtu.confirmed != size || a.mtuBlackhole.confirming {
		t.Fatal("a late ACK for a larger search probe left the suspicion", a.mtu.confirmed, a.mtuBlackhole)
	}
}
