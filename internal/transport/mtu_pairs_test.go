package transport

import (
	"fmt"
	"net/netip"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// A hint is the search's first proposal; confirming it skips the climb, and
// three losses narrow the search below it as for any size.
func TestMTUSearchHint(t *testing.T) {
	m, err := newMTUSearch(1500)
	if err != nil {
		t.Fatal(err)
	}
	m.hint = 1425
	if size, ok := m.next(); !ok || size != 1425 {
		t.Fatal("first proposal", size, ok)
	}
	for i := uint64(1); i <= mtuProbeAttempts; i++ {
		if err := m.sent(i, 1425); err != nil {
			t.Fatal(err)
		}
		m.lost(i)
	}
	if size, ok := m.next(); !ok || size != 1200+(1424-1200+1)/2 {
		t.Fatal("search below a lost hint", size, ok)
	}
	// An upward recheck reopens the interval: it bisects, not retrying the
	// hint that failed here.
	m.upper = m.ceiling
	if size, _ := m.next(); size == 1425 {
		t.Fatal("recheck retried a failed hint")
	}
	m.reset()
	if m.hint != 0 {
		t.Fatal("reset kept the hint")
	}
	m.hint = 1425
	if err := m.sent(10, 1425); err != nil || !m.acknowledged(10) || m.confirmed != 1425 {
		t.Fatal("hint not confirmed in one probe", err, m.confirmed)
	}
	if size, ok := m.next(); !ok || size != 1425+(1500-1425+1)/2 {
		t.Fatal("search above a confirmed hint", size, ok)
	}
	m.hint = 1300 // below confirmed: ignored
	if size, _ := m.next(); size == 1300 {
		t.Fatal("proposed a hint below the confirmed size")
	}
}

// Sizes are remembered by IP addresses, not ports, forgotten on evidence
// against them, and bounded.
func TestMTUPairTable(t *testing.T) {
	p := &pathCIDs{}
	app := func(local, remote string, confirmed int) *pathApplication {
		m, _ := newMTUSearch(1500)
		m.confirmed = confirmed
		return &pathApplication{network: &pathTuple{netip.MustParseAddrPort(local), netip.MustParseAddrPort(remote)}, mtu: &m}
	}
	p.noteMTUConfirmed(app("192.0.2.1:1", "192.0.2.2:2", 1425))
	same := app("192.0.2.1:3", "192.0.2.2:4", 1200)
	p.seedMTU(same)
	if same.mtu.hint != 1425 {
		t.Fatal("other ports on the same addresses not seeded", same.mtu.hint)
	}
	other := app("192.0.2.1:1", "192.0.2.9:2", 1200)
	p.seedMTU(other)
	if other.mtu.hint != 0 {
		t.Fatal("other addresses seeded")
	}
	p.forgetMTU(app("192.0.2.1:5", "192.0.2.2:6", 1200))
	fresh := app("192.0.2.1:3", "192.0.2.2:4", 1200)
	p.seedMTU(fresh)
	if fresh.mtu.hint != 0 || len(p.mtuPairs) != 0 {
		t.Fatal("forgotten size seeded")
	}
	for i := 0; i < maxMTUPairs+3; i++ {
		p.noteMTUConfirmed(app("192.0.2.1:1", netip.AddrPortFrom(netip.AddrFrom4([4]byte{198, 51, 100, byte(i)}), 2).String(), 1300+i))
	}
	if len(p.mtuPairs) != maxMTUPairs || p.mtuPairs[0].size != 1303 {
		t.Fatal("table not bounded oldest-first", len(p.mtuPairs), p.mtuPairs[0].size)
	}
	p.noteMTUConfirmed(app("192.0.2.1:1", "192.0.2.2:2", 1200)) // the minimum isn't evidence
	if len(p.mtuPairs) != maxMTUPairs {
		t.Fatal("recorded the minimum size")
	}
}

// After a NAT rebinding that keeps the addresses, the path probes the size
// it had confirmed and is back at it after one probe; a new remote address
// climbs from the minimum.
func TestPathMTURebindingReusesAddressPairSize(t *testing.T) {
	for _, version := range []wire.Version{wire.Version1, wire.Version2} {
		for _, tc := range []struct {
			name  string
			moved string
			first int
		}{{"port", "192.0.2.2:445", 1425}, {"address", "192.0.2.3:444", 1350}} {
			c, _ := sendingPathPair(t, version)
			c.config.allowIPMigration = true
			local := netip.MustParseAddrPort("192.0.2.1:443")
			remote := netip.MustParseAddrPort("192.0.2.2:444")
			if err := c.bindPreparedPath(1, local, remote); err != nil {
				t.Fatal(err)
			}
			app := c.multipath.paths[1].application
			app.validation.state = PathValidated
			app.budget.Validate()
			if err := c.startPathMTUSearch(1, 1500); err != nil {
				t.Fatal(err)
			}
			now := time.Unix(101, 0)
			send := func(size int) uint64 {
				t.Helper()
				pn := app.space.nextPN
				b, err := c.nextPacketOnPath(1, now)
				if err != nil || len(b) != size {
					t.Fatal(tc.name, "probe", len(b), size, err)
				}
				now = now.Add(time.Second)
				return pn
			}
			ack := func(pn uint64) {
				t.Helper()
				f := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}}
				if _, err := c.multipath.receiveACK(f, now, 0, 0, false); err != nil {
					t.Fatal(err)
				}
			}
			ack(send(1350))
			ack(send(1425))
			app.migration, _ = app.space.migrationSelection(*app.network)
			candidate, err := app.migration.observeAuthenticated(pathTuple{local, netip.MustParseAddrPort(tc.moved)}, 0, true, 1200, now, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			candidate.validation.state = PathValidated
			candidate.budget.Validate()
			if committed, err := c.commitPeerRebinding(1, candidate, now); err != nil || !committed {
				t.Fatal("commit", err)
			}
			if app.mtu.confirmed != 1200 {
				t.Fatal(tc.name, "rebinding kept the size without a probe")
			}
			ack(send(tc.first))
			if app.mtu.confirmed != tc.first {
				t.Fatal(tc.name, "confirmed", app.mtu.confirmed)
			}
		}
	}
}

// A second path on the same addresses, other ports, starts its search at the
// size the first confirmed.
func TestPathMTUNewPathReusesAddressPairSize(t *testing.T) {
	c, peer := sendingPathPair(t, wire.Version1)
	addValidatedPath(t, c, peer, 2, 10*time.Millisecond)
	local := netip.MustParseAddrPort("192.0.2.1:443")
	if err := c.bindPreparedPath(1, local, netip.MustParseAddrPort("192.0.2.2:444")); err != nil {
		t.Fatal(err)
	}
	if err := c.bindPreparedPath(2, netip.MustParseAddrPort("192.0.2.1:5000"), netip.MustParseAddrPort("192.0.2.2:5001")); err != nil {
		t.Fatal(err)
	}
	first := c.multipath.paths[1].application
	first.validation.state = PathValidated
	first.budget.Validate()
	if err := c.startPathMTUSearch(1, 1500); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(101, 0)
	for _, size := range []int{1350, 1425} {
		pn := first.space.nextPN
		if b, err := c.nextPacketOnPath(1, now); err != nil || len(b) != size {
			t.Fatal("probe", len(b), size, err)
		}
		f := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}}
		if _, err := c.multipath.receiveACK(f, now, 0, 0, false); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Second)
	}
	if err := c.startPathMTUSearch(2, 1500); err != nil {
		t.Fatal(err)
	}
	if size, ok := c.multipath.paths[2].application.mtu.next(); !ok || size != 1425 {
		t.Fatal("second path's first probe", size, ok)
	}
}

// A black hole the loss timer, not an ACK, confirms also drops the pair's
// size.
func TestPathMTUTimerBlackholeForgetsAddressPair(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	if err := c.bindPreparedPath(1, netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.2:444")); err != nil {
		t.Fatal(err)
	}
	a := c.multipath.paths[1].application
	a.validation.state = PathValidated
	a.budget.Validate()
	if err := c.startPathMTUSearch(1, 1500); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(101, 0)
	ack := func(pn uint64) {
		t.Helper()
		f := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}}
		if _, err := c.multipath.receiveACK(f, now, 0, 0, false); err != nil {
			t.Fatal(err)
		}
	}
	for _, size := range []int{1350, 1425} {
		if b, err := c.nextPacketOnPath(1, now); err != nil || len(b) != size {
			t.Fatal("probe", len(b), size, err)
		}
		pn := a.space.nextPN - 1             // read after sending, which may skip a number
		now = now.Add(50 * time.Millisecond) // an RTT, so the timer has a threshold
		ack(pn)
		now = now.Add(time.Second)
	}
	if len(c.multipath.mtuPairs) != 1 {
		t.Fatal("size not recorded")
	}
	// Two confirmation probes are already lost; the third is sent, then a
	// small packet that is acknowledged, so only the timer declares it lost.
	a.mtuBlackhole.confirming, a.mtuBlackhole.confirmLost = true, mtuProbeAttempts-1
	if b, err := c.nextPacketOnPath(1, now); err != nil || len(b) != 1425 || !a.mtuBlackhole.probing {
		t.Fatal("confirmation probe", len(b), err)
	}
	probe := a.space.nextPN - 1
	if err := c.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	if b, err := c.nextPacketOnPath(1, now.Add(time.Millisecond)); err != nil || b == nil || len(b) >= 1425 {
		t.Fatal("small packet", len(b), err)
	}
	small := a.space.nextPN - 1
	now = now.Add(2 * time.Millisecond)
	ack(small)
	if a.mtu.confirmed != 1425 || probe >= small {
		t.Fatal("fell back before the timer", a.mtu.confirmed)
	}
	deadline := a.timer.Deadline()
	if deadline.IsZero() {
		t.Fatal("no loss timer for the probe")
	}
	if err := c.expireMultipathRecovery(deadline); err != nil {
		t.Fatal(err)
	}
	if a.mtu.confirmed != minimumQUICMTU {
		t.Fatal("timer loss didn't confirm the black hole", a.mtu.confirmed)
	}
	if len(c.multipath.mtuPairs) != 0 {
		t.Fatal("the black-holed size stayed recorded for the address pair")
	}
}

// A search probe the kernel rejects proves that size doesn't fit on these
// addresses, so a remembered size at least as large is dropped; a smaller one
// says nothing about it and stays.
func TestMTUProbeWriteRejectionForgetsAddressPair(t *testing.T) {
	for _, tc := range []struct {
		name     string
		recorded int
		kept     bool
	}{{"equal", 1350, false}, {"above", 1425, false}, {"below", 1300, true}} {
		t.Run(tc.name, func(t *testing.T) {
			e, c := mtuWriteEndpoint(t, wire.Version1)
			defer e.Close()
			app := c.multipath.paths[1].application
			pair, _ := mtuPairOf(app)
			c.multipath.mtuPairs = []mtuPairSize{{pair, tc.recorded}}
			now := time.Unix(101, 0)
			out, err := e.NextDatagram(now)
			if err != nil || out == nil || out.mtu == nil || len(out.Data) != 1350 {
				t.Fatalf("probe output: %+v %v", out, err)
			}
			e.HandleWriteError(out, fmt.Errorf("write: %w", syscall.EMSGSIZE), now)
			if app.mtu.upper != 1349 {
				t.Fatal("EMSGSIZE did not narrow the search")
			}
			if kept := len(c.multipath.mtuPairs) == 1; kept != tc.kept {
				t.Fatalf("pair kept = %v, want %v", kept, tc.kept)
			}
		})
	}
}
