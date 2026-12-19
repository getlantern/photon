package transport

import (
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// settledStreamPair returns a server with path 1 bound and validated, a
// packet in flight on it so its recovery timer is armed, and a function that
// delivers the client's next packet of the given frames on path 1.
func settledStreamPair(t *testing.T) (server *Conn, app *pathApplication, deliver func(...wire.Frame), now *time.Time) {
	t.Helper()
	client, server := sendingPathPair(t, wire.Version1)
	local := netip.MustParseAddrPort("192.0.2.1:443")
	remote := netip.MustParseAddrPort("192.0.2.2:444")
	if err := client.bindPreparedPath(1, local, remote); err != nil {
		t.Fatal(err)
	}
	if err := server.bindPreparedPath(1, remote, local); err != nil {
		t.Fatal(err)
	}
	client.multipath.paths[1].application.budget.Validate()
	app = server.multipath.paths[1].application
	app.budget.Validate()
	clock := time.Unix(101, 0)
	now = &clock
	if err := server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	if raw, err := server.nextPacketOnPath(1, clock); err != nil || raw == nil {
		t.Fatal("server packet", err)
	}
	if app.timer.Deadline().IsZero() {
		t.Fatal("fixture: no recovery timer armed")
	}
	pn := uint64(0)
	deliver = func(frames ...wire.Frame) {
		t.Helper()
		var payload []byte
		for _, f := range frames {
			var err error
			if payload, err = f.Append(payload); err != nil {
				t.Fatal(err)
			}
		}
		payload = append(payload, make([]byte, 100)...)
		state := client.multipath.paths[1]
		raw := sealPathPayload(t, client.writeKeys(applicationSpace), state.peer.active[state.peer.current].cid, 1, pn, payload)
		pn++
		*now = now.Add(time.Millisecond)
		if err := server.handleBoundMultipathPacket(raw, remote, local, *now); err != nil {
			t.Fatal(err)
		}
	}
	return server, app, deliver, now
}

// A packet of STREAM frames alone on a settled path skips the recovery arm
// and the full statistics publish, and loses nothing by it: arming again
// gives the deadline the timer has, and a full publish the statistics.
func TestSettledStreamDataSkipsArmAndFullPublish(t *testing.T) {
	server, app, deliver, now := settledStreamPair(t)
	offset := uint64(0)
	stream := func() wire.StreamFrame {
		f := wire.StreamFrame{StreamID: 0, Offset: offset, Data: []byte("abc")}
		offset += 3
		return f
	}

	// It skips: a timer cleared beforehand stays clear (with the verifier,
	// which would arm it to check, off).
	saved := *app.timer
	*app.timer = recovery.Timer{}
	verify := verifySettledSkip
	verifySettledSkip = false
	deliver(stream())
	verifySettledSkip = verify
	if !app.timer.Deadline().IsZero() {
		t.Fatal("settled STREAM-only packet armed the recovery timer")
	}
	*app.timer = saved

	// And loses nothing: arming now gives the deadline it already has.
	before := app.timer.Deadline()
	deliver(stream())
	kept := app.timer.Deadline()
	server.armPathRecovery(1, *now)
	if !kept.Equal(before) || !app.timer.Deadline().Equal(kept) {
		t.Fatal("skipping the arm changed the deadline", before, kept, app.timer.Deadline())
	}
	got := server.Statistics()
	server.publishStatistics()
	if want := server.Statistics(); got != want || got.PacketsReceived != server.receivedTotals.packets {
		t.Fatalf("statistics %+v, a full publish %+v", got, want)
	}

	// Any other frame, or an unvalidated path, arms as before.
	for _, tc := range []struct {
		name   string
		frames []wire.Frame
		before func()
	}{
		{"PING", []wire.Frame{wire.PingFrame{}}, func() {}},
		{"STREAM with PING", []wire.Frame{stream(), wire.PingFrame{}}, func() {}},
		{"path with migration state", []wire.Frame{stream()}, func() {
			m, err := app.space.migrationSelection(*app.network)
			if err != nil {
				t.Fatal(err)
			}
			app.migration = m
		}},
		{"unvalidated path", []wire.Frame{stream()}, func() { app.migration, app.budget = nil, &Amplification{credit: 1 << 20} }},
	} {
		tc.before()
		*app.timer = recovery.Timer{}
		deliver(tc.frames...)
		if app.timer.Deadline().IsZero() {
			t.Fatal(tc.name, "didn't arm the recovery timer")
		}
	}
}

// A suppressed arm leaves the path's timer behind its inputs: the next
// STREAM-only packet arms it rather than skipping.
func TestSettledStreamDataArmsAfterSuppressedArm(t *testing.T) {
	server, app, deliver, now := settledStreamPair(t)
	app.routeBlocked = true
	server.armPathRecovery(1, *now)
	app.routeBlocked = false
	if !app.armStale {
		t.Fatal("a suppressed arm didn't mark the timer stale")
	}
	*app.timer = recovery.Timer{}
	deliver(wire.StreamFrame{StreamID: 0, Data: []byte("abc")})
	if app.timer.Deadline().IsZero() || app.armStale {
		t.Fatal("a STREAM-only packet skipped a stale arm")
	}
}

// A NEW_CONNECTION_ID can change whether any path can send, so it leaves
// every path's next packet arming, not only the path it came in on.
func TestNewConnectionIDMarksArmsStale(t *testing.T) {
	server, app, deliver, _ := settledStreamPair(t)
	zero := server.multipath.path(0).application
	zero.armStale, app.armStale = false, false
	next, lowest := uint64(0), ^uint64(0)
	for seq := range server.multipath.path(0).peer.active {
		next, lowest = max(next, seq+1), min(lowest, seq)
	}
	// Retiring the lowest keeps the active set within its limit.
	deliver(wire.NewConnectionIDFrame{Sequence: next, RetirePriorTo: lowest + 1, ConnectionID: []byte{9, 9, 9, 9, 9, 9, 9, 9}, StatelessResetToken: [16]byte{9}})
	if !zero.armStale {
		t.Fatal("NEW_CONNECTION_ID on path 1 left path 0's arm settled")
	}
}

// Abandoning the path statistics describe moves them to the survivor: the
// next STREAM-only packet, with no send between, publishes in full.
func TestSettledStreamDataAfterPathAbandon(t *testing.T) {
	server, app, deliver, _ := settledStreamPair(t)
	app.validation.state = PathValidated
	if err := server.abandonRequestedPath(0); err != nil {
		t.Fatal(err)
	}
	deliver(wire.StreamFrame{StreamID: 0, Data: []byte("abc")})
	got := server.Statistics()
	server.publishStatistics()
	if want := server.Statistics(); got != want {
		t.Fatalf("statistics after abandoning path 0: %+v, a full publish %+v", got, want)
	}
}

// On a lone path zero, the case statistics are cheapest for, a settled
// STREAM-only packet publishes only its counters: a planted value survives
// it, the counters are current, and the rest matches a full publish.
func TestSettledStreamDataCountersOnlyOnLonePath(t *testing.T) {
	c, peer := testPair(t, wire.Version1, streamParameters())
	drivePair(t, c, peer, false, false)
	local, remote := netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.2:444")
	if err := c.activateBasePath(local, remote); err != nil {
		t.Fatal(err)
	}
	if err := peer.activateBasePath(remote, local); err != nil {
		t.Fatal(err)
	}
	app := c.multipath.path(0).application
	if !app.budget.Validated() || app.migration != nil {
		t.Fatal("fixture: path zero not settled")
	}
	largest, _ := app.space.received.Largest()
	now := time.Unix(101, 0)
	offset := uint64(0)
	deliver := func() {
		t.Helper()
		largest++
		now = now.Add(time.Millisecond)
		raw := makePeerPacket(t, peer, applicationSpace, largest, wire.StreamFrame{StreamID: 1, Offset: offset, Data: []byte("abc")})
		offset += 3
		if err := c.handleBoundMultipathPacketECN(raw, local, remote, now, ECNUnknown); err != nil {
			t.Fatal(err)
		}
	}
	deliver() // a full publish first, recording the path
	if c.statsSource != app {
		t.Fatal("fixture: statistics don't describe the lone path")
	}

	verify := verifySettledSkip
	verifySettledSkip = false
	c.statistics.mu.Lock()
	c.statistics.value.MinRTT = 12345
	c.statistics.mu.Unlock()
	deliver()
	verifySettledSkip = verify
	got := c.Statistics()
	if got.MinRTT != 12345 {
		t.Fatal("a settled STREAM-only packet published in full")
	}
	if got.PacketsReceived != c.receivedTotals.packets || got.BytesReceived != c.receivedTotals.bytes {
		t.Fatal("counters not published", got.PacketsReceived, c.receivedTotals.packets)
	}

	c.publishStatistics()
	deliver() // with the verifier on: the fast publish equals a full one
	got = c.Statistics()
	c.publishStatistics()
	if want := c.Statistics(); got != want {
		t.Fatalf("counters-only %+v, a full publish %+v", got, want)
	}
}

// A network change resets a path's recovery and clears its timer without
// arming it: the next STREAM-only packet arms it rather than skipping.
func TestSettledStreamDataArmsAfterRecoveryReset(t *testing.T) {
	_, app, deliver, _ := settledStreamPair(t)
	app.resetMigrationRecovery()
	if !app.armStale {
		t.Fatal("a recovery reset left the arm settled")
	}
	deliver(wire.StreamFrame{StreamID: 0, Data: []byte("abc")})
	if app.armStale {
		t.Fatal("a STREAM-only packet skipped the arm after a recovery reset")
	}
}
