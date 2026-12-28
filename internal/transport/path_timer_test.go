package transport

import (
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
	"github.com/getlantern/photon/qlog"
)

func TestMultipathPTOProbe(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		client, server := sendingPathPair(t, v)
		// A PTO mustn't cut the window, which only NewReno would otherwise do.
		useNewReno(t, client)
		now := time.Unix(101, 0)
		app := client.multipath.paths[1].application
		app.budget.Validate()
		if err := client.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
			t.Fatal(err)
		}
		if b, err := client.nextPacketOnPath(1, now); err != nil || b == nil {
			t.Fatal(err)
		}
		deadline := app.timer.Deadline()
		if deadline.IsZero() {
			t.Fatal("missing PTO")
		}
		if err := client.expireMultipathRecovery(deadline.Add(-time.Nanosecond)); err != nil {
			t.Fatal(err)
		}
		if app.probePending {
			t.Fatal("early PTO")
		}
		flight, window := app.sent.BytesInFlight, app.congestion.Window()
		if err := client.expireMultipathRecovery(deadline); err != nil {
			t.Fatal(err)
		}
		if !app.probePending || app.timer.Backoff() != 1 || app.sent.BytesInFlight != flight || app.congestion.Window() != window {
			t.Fatal("PTO declared loss or did not request probe")
		}
		// Repeated callbacks cannot double backoff or enqueue duplicate probes.
		if err := client.expireMultipathRecovery(deadline); err != nil {
			t.Fatal(err)
		}
		if len(app.space.queue) != 1 || app.timer.Backoff() != 1 {
			t.Fatal("duplicate PTO")
		}
		app.sent.BytesInFlight = window // Force the congestion gate closed.
		beforeZero := client.spaces[applicationSpace].nextPN
		id, raw, err := client.nextMultipathPacket(deadline)
		if err != nil || id != 1 || raw == nil {
			t.Fatal("probe blocked by congestion", id, err)
		}
		if app.probePending || !app.timer.Deadline().After(deadline) || client.spaces[applicationSpace].nextPN != beforeZero {
			t.Fatal("probe accounting/rearm")
		}
		if err := server.handleMultipathPacket(raw, deadline); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMultipathPTOSuppressedByCreditAndAbandonment(t *testing.T) {
	client, _ := sendingPathPair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := client.multipath.paths[1].application
	app.budget.Validate()
	if err := client.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.nextPacketOnPath(1, now); err != nil {
		t.Fatal(err)
	}
	deadline := app.timer.Deadline()
	*app.budget = Amplification{}
	if err := client.expireMultipathRecovery(deadline); err != nil {
		t.Fatal(err)
	}
	if app.probePending || app.timer.Backoff() != 0 || !app.timer.Deadline().IsZero() {
		t.Fatal("PTO without credit")
	}
	app.budget.Validate()
	if _, err := client.multipath.beginAbandon(1); err != nil {
		t.Fatal(err)
	}
	if err := client.expireMultipathRecovery(deadline); err != nil {
		t.Fatal(err)
	}
	if app.probePending || app.timer.Backoff() != 0 {
		t.Fatal("PTO on abandoned path")
	}
}

func TestMultipathTimeThresholdLoss(t *testing.T) {
	client, _ := sendingPathPair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := client.multipath.paths[1].application
	log := &eventLog{}
	client.qlog = log
	// NewReno cuts the window on loss; BBR, as draft-07, doesn't.
	useNewReno(t, client)
	app.budget.Validate()
	for i := 0; i < 2; i++ {
		if err := client.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
			t.Fatal(err)
		}
		if b, err := client.nextPacketOnPath(1, now); err != nil || b == nil {
			t.Fatal(err)
		}
	}
	maxDelay := time.Duration(client.peerParams.MaxAckDelay) * time.Millisecond
	events, err := client.multipath.receiveACK(wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 1, Largest: 1}}}}, now.Add(time.Millisecond), 0, maxDelay, true)
	if err != nil || len(events.Lost) != 0 {
		t.Fatal("premature loss", events, err)
	}
	client.armPathRecovery(1, now.Add(time.Millisecond))
	deadline := app.timer.Deadline()
	window := app.congestion.Window()
	if deadline.IsZero() || !deadline.After(now.Add(time.Millisecond)) {
		t.Fatal("missing loss timer")
	}
	if err := client.expireMultipathRecovery(deadline); err != nil {
		t.Fatal(err)
	}
	if app.sent.BytesInFlight != 0 || app.congestion.Window() >= window || app.probePending || len(app.space.queue) != 1 {
		t.Fatal("loss did not requeue and reduce congestion")
	}
	if app.space.queue[0] != app.space.sent.get(0) {
		t.Fatal("lost retransmission lost logical identity")
	}
	// The timer's loss is traced with its path and the time threshold.
	var lost []qlog.PacketLost
	for _, e := range log.events {
		if e, ok := e.(qlog.PacketLost); ok {
			lost = append(lost, e)
		}
	}
	if len(lost) != 1 || lost[0].Header != (qlog.PacketHeader{PacketType: qlog.PacketType1RTT, PacketNumber: 0}) || lost[0].PathID == nil || *lost[0].PathID != 1 || lost[0].Trigger != qlog.PacketLossTimeThreshold {
		t.Fatalf("packet_lost %+v", lost)
	}
}

func TestMultipathProbeSurvivesLateACK(t *testing.T) {
	client, _ := sendingPathPair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := client.multipath.paths[1].application
	app.budget.Validate()
	if err := client.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	if b, err := client.nextPacketOnPath(1, now); err != nil || b == nil {
		t.Fatal(err)
	}
	deadline := app.timer.Deadline()
	if err := client.expireMultipathRecovery(deadline); err != nil {
		t.Fatal(err)
	}
	ack := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 0, Largest: 0}}}}
	_, err := client.multipath.receiveReliableACK(ack, deadline, 0, 25*time.Millisecond, true, func(item *sendItem) error { client.queuedBytes -= item.bytes; return nil })
	if err != nil {
		t.Fatal(err)
	}
	// Credit disappearing while a probe waits cannot authorize a transmission.
	*app.budget = Amplification{}
	if b, err := client.nextPacketOnPath(1, deadline); err != nil || b != nil {
		t.Fatal("probe bypassed credit", err)
	}
	if !app.probePending || app.space.nextPN != 1 {
		t.Fatal("blocked probe consumed")
	}
	app.budget.Validate()
	if b, err := client.nextPacketOnPath(1, deadline); err != nil || b == nil {
		t.Fatal("late ACK stranded probe", err)
	}
	if app.probePending || app.space.nextPN != 2 {
		t.Fatal("replacement probe accounting")
	}
}

// A dead path backs off as long as another answers. Once that one dies too, the
// connection is cut off, and both probe often: either network may return first.
func TestPathsCutOff(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	c.config.Parameters.MaxIdleTimeout = 0
	c.peerParams.MaxIdleTimeout = 0
	start := time.Unix(101, 0)
	ping := func(id uint64) {
		if err := c.queueFrameOnPath(id, wire.PingFrame{}); err != nil {
			t.Fatal(err)
		}
	}
	for id := range c.multipath.all() {
		app := c.multipath.path(id).application
		app.budget.Validate()
		app.sent.RTT.Smoothed, app.sent.RTT.Variation, app.sent.RTT.Sampled = 50*time.Millisecond, 0, true
		ping(id)
	}
	const died = 60 * time.Second // when path 0 does
	last := [2]time.Duration{}
	var backedOff time.Duration
	for now := start; now.Sub(start) < died+40*time.Second; {
		at := now.Sub(start)
		for {
			id, raw, err := c.nextMultipathPacket(now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
			if id == 1 && at < died {
				backedOff = max(backedOff, at-last[1])
			}
			last[id] = at
			if id == 0 && at < died {
				n := c.multipath.path(0).application.space.nextPN - 1
				if _, err := c.multipath.receiveACK(wire.PathAckFrame{AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: n, Largest: n}}}}, now.Add(time.Millisecond), 0, 0, true); err != nil {
					t.Fatal(err)
				}
				c.armPathRecovery(0, now)
			}
		}
		if at > died+5*time.Second {
			for id, sent := range last {
				if at-sent > 4*time.Second {
					t.Fatalf("path %d quiet for %v, %v after the outage began", id, at-sent, at-died)
				}
			}
		}
		next := now.Add(time.Second)
		if due := c.multipathRecoveryDeadline(); !due.IsZero() && due.Before(next) {
			next = due
		}
		if !next.After(now) {
			next = now.Add(time.Millisecond)
		}
		if next.Sub(start)/time.Second != at/time.Second && next.Sub(start) < died+time.Second {
			ping(0) // path 0 stays busy
		}
		now = next
		if err := c.expireMultipathRecovery(now); err != nil {
			t.Fatal(err)
		}
	}
	if backedOff < 10*time.Second {
		t.Fatal("the dead path sent every", backedOff, "beside a live one")
	}

	// Only a path that could carry data counts.
	if !c.cutOff() {
		t.Fatal("not cut off")
	}
	app := c.multipath.path(0).application
	*app.timer = recovery.Timer{}
	for n := range 2 { // as after an ordinary loss
		if c.armPathRecovery(0, start); app.timer.Backoff() != uint32(n) {
			t.Fatal("backoff", app.timer.Backoff())
		}
		app.timer.Expire(app.sent, app.timer.Deadline())
	}
	if c.cutOff() {
		t.Fatal("cut off beside a path that owes no answer")
	}
	*app.timer, *c.multipath.path(1).application.timer = *c.multipath.path(1).application.timer, recovery.Timer{}
	c.multipath.path(1).application.validation.state = PathValidating
	if !c.cutOff() {
		t.Fatal("a path still being validated counts")
	}
}

// Abandoning the one path that answered leaves the connection cut off: the
// path left, backed off beside it, probes again soon.
func TestAbandonLeavesPathsCutOff(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	now := time.Unix(101, 0)
	dead := c.multipath.path(1).application
	dead.budget.Validate()
	dead.sent.RTT.Smoothed, dead.sent.RTT.Variation, dead.sent.RTT.Sampled = 50*time.Millisecond, 0, true
	if err := c.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if raw, err := c.nextPacketOnPath(1, now); err != nil || raw == nil {
			t.Fatal("no probe", err)
		}
		if due := dead.timer.Deadline(); due.Sub(now) < time.Minute/2 {
			now = due
			if err := c.expireMultipathRecovery(now); err != nil {
				t.Fatal(err)
			}
		} else {
			break
		}
	}
	if gap := dead.timer.Deadline().Sub(now); gap < 10*time.Second {
		t.Fatal("not backed off beside a live path:", gap)
	}
	if err := c.abandonFailedPath(0); err != nil {
		t.Fatal(err)
	}
	if gap := dead.timer.Deadline().Sub(now); gap > 4*time.Second {
		t.Fatal("next probe in", gap)
	}
	// But not when its ledger is nearly full of packets nobody acknowledges.
	for dead.sent.Outstanding(recovery.Application) < maxSentPackets+probeHeadroom/2 {
		if err := dead.sent.OnSent(recovery.Application, recovery.Packet{Number: dead.space.nextPN, SentAt: now, Bytes: 50, AckEliciting: true, InFlight: true}); err != nil {
			t.Fatal(err)
		}
		dead.space.nextPN++
	}
	c.armPathRecovery(1, now)
	if gap := dead.timer.Deadline().Sub(now); gap < 10*time.Second {
		t.Fatal("a held PTO took the ledger's last room:", gap)
	}
}
