package transport

import (
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

var (
	probeClient = netip.MustParseAddrPort("192.0.2.1:443")
	probeServer = netip.MustParseAddrPort("192.0.2.2:444")
)

// probePair is a client and server on one validated path whose client can
// probe from other sockets and whose server accepts peer migration.
func probePair(t *testing.T, v wire.Version) (*Conn, *Conn) {
	t.Helper()
	params := streamParameters()
	params.ActiveConnectionIDLimit = 8
	c, s := testPair(t, v, params)
	drivePair(t, c, s, false, false)
	if err := c.activateBasePath(probeClient, probeServer); err != nil {
		t.Fatal(err)
	}
	if err := s.activateBasePath(probeServer, probeClient); err != nil {
		t.Fatal(err)
	}
	c.peerParams.DisableActiveMigration = false
	s.config.allowCandidateMigration, s.config.allowFreshCIDMigration = true, true
	return c, s
}

// exchangeProbes delivers every due client probe before the server writes,
// then every server probe, each millisecond until done or limit passes.
func exchangeProbes(t *testing.T, c, s *Conn, now time.Time, limit time.Duration, done func() bool) time.Time {
	t.Helper()
	for start := now; !done() && now.Sub(start) < limit; {
		now = now.Add(time.Millisecond)
		for {
			raw, tuple, err := c.nextLocalMigrationProbe(0, now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
			if err := s.handleBoundMultipathPacket(raw, probeServer, tuple.local, now); err != nil {
				t.Fatal(err)
			}
		}
		for {
			raw, tuple, err := s.nextMigrationProbe(0, now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
			if err := c.handleBoundMultipathPacket(raw, tuple.remote, probeServer, now); err != nil {
				t.Fatal(err)
			}
		}
	}
	return now
}

func allValidated(candidates []*migrationCandidate) func() bool {
	return func() bool {
		for _, candidate := range candidates {
			if candidate.validation.state != PathValidated {
				return false
			}
		}
		return true
	}
}

// TestServerAnswersEveryProbedTuple: a server answers PATH_CHALLENGE on every
// authenticated tuple (RFC 9000 section 8.2.2), not only on the one its
// migration slot tracks. Staged probes from several client sockets, sent
// before the server's next output, all validate on their first exchange
// instead of waiting a one-second retransmission each. That holds whether a
// newer probe displaces the slot's candidate or a nominated migration holds
// the slot so no probe can.
func TestServerAnswersEveryProbedTuple(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		for _, tc := range []struct {
			staged  int
			migrate bool
		}{{2, false}, {3, false}, {2, true}} {
			t.Run(fmt.Sprintf("%s/staged=%d/migrate=%v", v, tc.staged, tc.migrate), func(t *testing.T) {
				c, s := probePair(t, v)
				start := time.Unix(101, 0)
				var candidates []*migrationCandidate
				if tc.migrate {
					migration, err := c.prepareLocalMigration(0, netip.AddrPortFrom(probeClient.Addr(), 600), start)
					if err != nil {
						t.Fatal(err)
					}
					candidates = append(candidates, migration)
				}
				for i := range tc.staged {
					candidate, err := c.prepareLocalPathProbe(0, netip.AddrPortFrom(probeClient.Addr(), uint16(500+i)), start)
					if err != nil {
						t.Fatal(err)
					}
					candidates = append(candidates, candidate)
				}
				now := exchangeProbes(t, c, s, start, 500*time.Millisecond, allValidated(candidates))
				for i, candidate := range candidates {
					if candidate.validation.state != PathValidated {
						t.Fatal("probe", i, "unanswered after", now.Sub(start), candidate.validation.state)
					}
				}
				app := s.multipath.paths[0].application
				if !tc.migrate && app.network.remote != probeClient {
					t.Fatal("server switched on probing-only packets")
				}
				if len(app.migration.responders) == 0 {
					t.Fatal("no responder answered beside the slot")
				}
				for _, r := range app.migration.responders {
					if len(r.validation.probes) != 0 || r.validation.pending || r.validation.state == PathValidated {
						t.Fatal("responder challenged its tuple", r.tuple)
					}
				}
			})
		}
	}
}

// TestSwitchToAnsweredTupleKeepsCID: when the client switches to a tuple a
// responder answered, the server's new candidate there takes over the peer
// CID the responder already sent to that address rather than spending
// another.
func TestSwitchToAnsweredTupleKeepsCID(t *testing.T) {
	c, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	var candidates []*migrationCandidate
	for i := range 2 {
		candidate, err := c.prepareLocalPathProbe(0, netip.AddrPortFrom(probeClient.Addr(), uint16(500+i)), now)
		if err != nil {
			t.Fatal(err)
		}
		candidates = append(candidates, candidate)
	}
	now = exchangeProbes(t, c, s, now, 500*time.Millisecond, allValidated(candidates))
	app := s.multipath.paths[0].application
	target := candidates[0].tuple.local
	var answered *migrationCandidate
	for _, r := range app.migration.responders {
		if r.tuple.remote == target {
			answered = r
		}
	}
	if answered == nil || !answered.hasPeerSequence {
		t.Fatal("no responder holding a CID for the first probe")
	}
	spent := answered.peerSequence
	if err := c.commitLocalMigration(0, candidates[0], now); err != nil {
		t.Fatal(err)
	}
	streamID, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.WriteStream(streamID, []byte("data"), false); err != nil {
		t.Fatal(err)
	}
	var candidate *migrationCandidate
	for range 100 {
		now = now.Add(time.Millisecond)
		_, tuple, raw, err := c.nextBoundMultipathPacket(now)
		if err != nil {
			t.Fatal(err)
		}
		if raw != nil {
			if err := s.handleBoundMultipathPacket(raw, probeServer, tuple.local, now); err != nil {
				t.Fatal(err)
			}
		}
		if app.migration != nil && app.migration.candidate != nil && app.migration.candidate.tuple.remote == target {
			candidate = app.migration.candidate
			break
		}
	}
	if candidate == nil {
		t.Fatal("server took no candidate for the switch")
	}
	if !candidate.hasPeerSequence || candidate.peerSequence != spent {
		t.Fatal("switch spent another CID", candidate.peerSequence, "not", spent)
	}
	if app.ownsProbeResponder(answered) {
		t.Fatal("responder kept beside the candidate for its tuple")
	}
	if peer, ok := s.multipath.path(0).peer.active[spent]; !ok || peer.reservation != candidate {
		t.Fatal("CID not handed to the candidate", spent, ok)
	}
}

// TestDisplacedProbeKeepsCIDUntilExpiry: a probe the slot answered and then
// gave to a newer one keeps the peer CID that carried its response until it
// expires. Retiring it at once races that response: the peer can process the
// RETIRE, sent on the established path, first and drop the response.
func TestDisplacedProbeKeepsCIDUntilExpiry(t *testing.T) {
	c, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	first, err := c.prepareLocalPathProbe(0, netip.AddrPortFrom(probeClient.Addr(), 500), now)
	if err != nil {
		t.Fatal(err)
	}
	deliver := func(want *migrationCandidate) {
		t.Helper()
		for range maxLocalMigrations {
			raw, tuple, err := c.nextLocalMigrationProbe(0, now)
			if err != nil || raw == nil {
				t.Fatal("no client probe", err)
			}
			if err := s.handleBoundMultipathPacket(raw, probeServer, tuple.local, now); err != nil {
				t.Fatal(err)
			}
			if tuple == want.tuple {
				return
			}
		}
		t.Fatal("no probe from", want.tuple)
	}
	deliver(first)
	app := s.multipath.paths[0].application
	slot := app.migration.candidate
	if slot == nil {
		t.Fatal("first probe not taken")
	}
	// The server answers, spending a client CID on the first tuple.
	for {
		raw, tuple, err := s.nextMigrationProbe(0, now)
		if err != nil {
			t.Fatal(err)
		}
		if raw == nil {
			break
		}
		if err := c.handleBoundMultipathPacket(raw, tuple.remote, probeServer, now); err != nil {
			t.Fatal(err)
		}
	}
	if slot.responsePending != nil || !slot.hasPeerSequence {
		t.Fatal("first probe unanswered")
	}
	spent := slot.peerSequence
	second, err := c.prepareLocalPathProbe(0, netip.AddrPortFrom(probeClient.Addr(), 501), now)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Millisecond)
	deliver(second)
	if app.migration.candidate == slot || !app.ownsProbeResponder(slot) {
		t.Fatal("displaced probe not kept as a responder")
	}
	peers := s.multipath.path(0).peer
	if _, _, err := s.nextMigrationProbe(0, now); err != nil {
		t.Fatal(err)
	}
	if peer, ok := peers.active[spent]; !ok || peer.reservation != slot {
		t.Fatal("CID that carried the response retired at displacement")
	}
	now = slot.validation.expires
	for range 4 {
		if _, _, err := s.nextMigrationProbe(0, now); err != nil {
			t.Fatal(err)
		}
	}
	if app.ownsProbeResponder(slot) {
		t.Fatal("responder outlived its expiry")
	}
	if _, ok := peers.active[spent]; ok {
		t.Fatal("expired responder's CID not retired")
	}
}

// TestProbeResponderHooks: responders are bounded, hold batched output while
// they owe a response, wake the connection for their expiry and pacing, and
// go with a failed local socket.
func TestProbeResponderHooks(t *testing.T) {
	_, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := s.multipath.paths[0].application
	var err error
	if app.migration, err = newMigrationSelection(*app.network); err != nil {
		t.Fatal(err)
	}
	m := app.migration
	other := netip.MustParseAddrPort("192.0.2.2:8443")
	var first *migrationCandidate
	for i := range maxProbeResponders + 1 {
		tuple := pathTuple{other, netip.AddrPortFrom(probeClient.Addr(), uint16(500+i))}
		r, err := m.responder(tuple, true, true, 1200, now, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if i == maxProbeResponders {
			if r != nil {
				t.Fatal("responders past the bound")
			}
			break
		}
		if r == nil || !r.respondOnly {
			t.Fatal("responder", i, "refused")
		}
		if first == nil {
			first = r
		}
	}
	if app.migrating() {
		t.Fatal("idle responders hold batched output")
	}
	if err := first.queueResponse(wire.PathResponseFrame{Data: [8]byte{1}}); err != nil {
		t.Fatal(err)
	}
	if !app.migrating() {
		t.Fatal("owed response doesn't hold batched output")
	}
	saved := m.responders
	m.responders = nil
	base := s.multipathPathsDeadline()
	m.responders = saved
	soon := now.Add(time.Microsecond)
	if !base.IsZero() && !soon.Before(base) {
		t.Fatal("test needs a deadline before", base)
	}
	for _, r := range m.responders {
		r.validation.expires = now.Add(time.Hour)
	}
	first.validation.expires = soon
	if got := s.multipathPathsDeadline(); !got.Equal(soon) {
		t.Fatal("responder expiry doesn't wake the connection", got)
	}
	first.validation.expires = now.Add(time.Hour)
	first.pacingAt = soon
	if got := s.multipathPathsDeadline(); !got.Equal(soon) {
		t.Fatal("paced response doesn't wake the connection", got)
	}
	router, err := NewRouter(len(s.config.LocalCID), 1)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := &ServerEndpoint{router: router, accepts: newAcceptQueue(0), announced: make(map[*Conn]bool)}
	if err := endpoint.router.Add(s, probeClient); err != nil {
		t.Fatal(err)
	}
	endpoint.conns = []*Conn{s}
	endpoint.networks = map[*Conn]*networkOwner{s: {conn: s, primary: pathTuple{probeServer, probeClient}, activationChecked: true}}
	endpoint.locals = map[netip.AddrPort]bool{probeServer: true, other: true}
	endpoint.failLocalSocket(other, errSocketRemoved)
	if len(app.migration.responders) != 0 {
		t.Fatal("responders kept on a failed socket")
	}
}

// TestResponderLastsWhilePeerProbes: each fresh challenge keeps a responder,
// and the CID it answers with, for another three PTOs, so a response is never
// followed closely by that CID's retirement while the peer still probes.
func TestResponderLastsWhilePeerProbes(t *testing.T) {
	c, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	// A nominated migration holds the slot, so the staged probe gets a responder.
	if _, err := c.prepareLocalMigration(0, netip.AddrPortFrom(probeClient.Addr(), 600), now); err != nil {
		t.Fatal(err)
	}
	staged, err := c.prepareLocalPathProbe(0, netip.AddrPortFrom(probeClient.Addr(), 500), now)
	if err != nil {
		t.Fatal(err)
	}
	app := s.multipath.paths[0].application
	var r *migrationCandidate
	sentFromStaged := 0
	// Server output is lost, so the client keeps retransmitting.
	for end := now.Add(10 * time.Second); now.Before(end) && sentFromStaged < 2; now = now.Add(10 * time.Millisecond) {
		for {
			raw, tuple, err := c.nextLocalMigrationProbe(0, now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
			if err := s.handleBoundMultipathPacket(raw, probeServer, tuple.local, now); err != nil {
				t.Fatal(err)
			}
			if tuple == staged.tuple {
				sentFromStaged++
			}
		}
		for {
			raw, _, err := s.nextMigrationProbe(0, now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
		}
		if r == nil && app.migration != nil {
			for _, candidate := range app.migration.responders {
				if candidate.tuple.remote == staged.tuple.local {
					r = candidate
				}
			}
		}
	}
	if r == nil || sentFromStaged < 2 {
		t.Fatal("no retransmitted probe to a responder", sentFromStaged)
	}
	if want := now.Add(3 * s.migrationPTO(app)); r.validation.expires.Before(want.Add(-20*time.Millisecond)) || !app.ownsProbeResponder(r) {
		t.Fatal("retransmitted challenge didn't keep the responder", r.validation.expires, want)
	}
}

// TestIdleResponderYieldsCID: responders hold peer CIDs past their responses,
// but a candidate that can't reserve one evicts the oldest idle responder,
// whose CID the next sweep retires for the peer to replace. One that still
// owes a response keeps its CID.
func TestIdleResponderYieldsCID(t *testing.T) {
	_, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := s.multipath.paths[0].application
	var err error
	if app.migration, err = newMigrationSelection(*app.network); err != nil {
		t.Fatal(err)
	}
	m := app.migration
	peers := s.multipath.path(0).peer
	var held []*migrationCandidate
	for i := 0; ; i++ {
		r, err := m.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), uint16(500+i))}, true, true, 1200, now, time.Second)
		if err != nil || r == nil {
			t.Fatal("responder", i, err)
		}
		seq, ok := peers.reserveMigrationID(r)
		if !ok {
			m.responders = m.responders[:len(m.responders)-1]
			break
		}
		r.peerSequence, r.hasPeerSequence = seq, true
		held = append(held, r)
	}
	if len(held) < 2 {
		t.Fatal("test needs two CIDs held", len(held))
	}
	// The oldest still owes a response; the next one is idle.
	if err := held[0].queueResponse(wire.PathResponseFrame{Data: [8]byte{1}}); err != nil {
		t.Fatal(err)
	}
	slot, err := m.observeProbingAuthenticated(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 600)}, 10, false, 1200, now, time.Second, false)
	if err != nil || slot == nil {
		t.Fatal("slot candidate", err)
	}
	slot.freshCID = true
	if _, _, err := s.nextMigrationProbe(0, now); err != nil {
		t.Fatal(err)
	}
	if !app.ownsProbeResponder(held[0]) {
		t.Fatal("responder owing a response evicted")
	}
	evicted := held[1]
	if evicted.validation.state != PathValidationFailed {
		t.Fatal("idle responder not evicted")
	}
	// Retired in the same pass, not left for unrelated output to sweep.
	if app.ownsProbeResponder(evicted) {
		t.Fatal("evicted responder kept")
	}
	if peer, ok := peers.active[evicted.peerSequence]; ok && peer.reservation == evicted {
		t.Fatal("evicted responder's CID not released")
	}
	// Never sent, so released without a RETIRE and reserved at once.
	if !slot.hasPeerSequence || slot.peerSequence != evicted.peerSequence {
		t.Fatal("slot didn't take the freed CID", slot.hasPeerSequence, slot.peerSequence, evicted.peerSequence)
	}
}

// TestRevokedResponderAnswersOnReplacement: a responder whose peer CID the
// peer revoked answers on a replacement, and without one holds what it owes
// until a CID is free or it expires, instead of dropping a fresh challenge's
// response for the peer to retransmit.
func TestRevokedResponderAnswersOnReplacement(t *testing.T) {
	for _, spare := range []bool{true, false} {
		t.Run(map[bool]string{true: "replacement", false: "none"}[spare], func(t *testing.T) {
			_, s := probePair(t, wire.Version1)
			now := time.Unix(101, 0)
			app := s.multipath.paths[0].application
			var err error
			if app.migration, err = newMigrationSelection(*app.network); err != nil {
				t.Fatal(err)
			}
			r, err := app.migration.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 500)}, true, true, 1200, now, time.Second)
			if err != nil || r == nil {
				t.Fatal(err)
			}
			peers := s.multipath.path(0).peer
			seq, ok := peers.reserveMigrationID(r)
			if !ok {
				t.Fatal("no CID")
			}
			r.peerSequence, r.hasPeerSequence = seq, true
			peers.deleteActive(seq) // as a RetirePriorTo does
			if !spare {
				for other, id := range peers.active {
					if other != peers.current {
						id.used = true
						peers.setActive(other, id)
					}
				}
			}
			if err := r.queueResponse(wire.PathResponseFrame{Data: [8]byte{1}}); err != nil {
				t.Fatal(err)
			}
			raw, _, err := s.nextMigrationProbe(0, now)
			if err != nil {
				t.Fatal(err)
			}
			if !spare {
				if raw != nil || r.responsePending == nil || !app.migrating() || !app.ownsProbeResponder(r) {
					t.Fatal("responder without a free CID sent or dropped what it owes", raw != nil)
				}
				return
			}
			if raw == nil || r.responsePending != nil {
				t.Fatal("revoked responder didn't answer on a replacement CID")
			}
			if !r.hasPeerSequence || r.peerSequence == seq {
				t.Fatal("answered without a new reservation", r.peerSequence, seq)
			}
		})
	}
}

// TestReusedDCIDResponderLeavesNewCurrentCID: a responder admitted on a
// reused DCID answers on the established peer CID, but once a commit moves
// that CID to another address it answers on one of the tuple's own instead
// (RFC 9000, section 9.5).
func TestReusedDCIDResponderLeavesNewCurrentCID(t *testing.T) {
	_, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := s.multipath.paths[0].application
	var err error
	if app.migration, err = newMigrationSelection(*app.network); err != nil {
		t.Fatal(err)
	}
	peers := s.multipath.path(0).peer
	r, err := app.migration.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 500)}, true, false, 3600, now, time.Second)
	if err != nil || r == nil {
		t.Fatal(err)
	}
	old := peers.current
	r.reuseSequence, r.hasReuseSequence = old, true
	queue := func(b byte) {
		if err := r.queueResponse(wire.PathResponseFrame{Data: [8]byte{b}}); err != nil {
			t.Fatal(err)
		}
	}
	dcid := func(raw []byte, seq uint64) bool {
		cid := peers.active[seq].cid
		return len(raw) > len(cid) && string(raw[1:1+len(cid)]) == string(cid)
	}
	queue(1)
	raw, _, err := s.nextMigrationProbe(0, now)
	if err != nil || raw == nil || !dcid(raw, old) || r.freshCID {
		t.Fatal("reused-DCID responder didn't answer on the established CID", raw != nil, err)
	}
	// A commit elsewhere moves the established CID to another address.
	moved := false
	for seq, id := range peers.active {
		if seq != old && id.reservation == nil && len(id.cid) != 0 {
			id.used = true
			peers.setActive(seq, id)
			peers.current, moved = seq, true
			break
		}
	}
	if !moved {
		t.Fatal("no CID to commit")
	}
	queue(2)
	now = now.Add(time.Millisecond)
	raw, _, err = s.nextMigrationProbe(0, now)
	if err != nil || raw == nil {
		t.Fatal("responder didn't answer", err)
	}
	if dcid(raw, peers.current) || !r.freshCID || !r.hasPeerSequence || r.peerSequence == peers.current || r.peerSequence == old {
		t.Fatal("responder sent the newly committed CID to its own address", r.freshCID, r.peerSequence, peers.current)
	}
}

// TestReusedDCIDResponderAuthorizedAtAdmission: the established CID a reused
// DCID authorizes is the one current when the challenge arrived, so a commit
// before the responder's first send still moves it to a CID of its own.
func TestReusedDCIDResponderAuthorizedAtAdmission(t *testing.T) {
	for _, nominated := range []bool{false, true} {
		t.Run(map[bool]string{false: "displaced", true: "beside-nomination"}[nominated], func(t *testing.T) {
			testReusedDCIDResponderAuthorizedAtAdmission(t, nominated)
		})
	}
}

func testReusedDCIDResponderAuthorizedAtAdmission(t *testing.T, nominated bool) {
	c, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := s.multipath.paths[0].application
	answered := netip.AddrPortFrom(probeClient.Addr(), 500)
	slot := netip.AddrPortFrom(probeClient.Addr(), 600)
	pn := uint64(5000)
	send := func(from netip.AddrPort, frames ...wire.Frame) {
		t.Helper()
		pn++
		raw := makePeerPacket(t, c, applicationSpace, pn, frames...)
		if err := s.handleBoundMultipathPacket(raw, probeServer, from, now); err != nil {
			t.Fatal(err)
		}
	}
	if nominated {
		// The slot is held by a nomination, so the probe gets a new responder.
		send(slot, wire.PathChallengeFrame{Data: [8]byte{2}}, wire.PingFrame{})
		send(answered, wire.PathChallengeFrame{Data: [8]byte{1}})
	} else {
		// The probe takes the slot and is displaced into a responder.
		send(answered, wire.PathChallengeFrame{Data: [8]byte{1}})
		send(slot, wire.PathChallengeFrame{Data: [8]byte{2}})
	}
	if len(app.migration.responders) != 1 {
		t.Fatal("setup: no responder beside the slot")
	}
	r := app.migration.responders[0]
	if r.freshCID || r.responsePending == nil {
		t.Fatal("setup: responder not on a reused DCID or owing nothing")
	}
	peers := s.multipath.path(0).peer
	moved := false
	for seq, id := range peers.active {
		if seq != peers.current && id.reservation == nil && len(id.cid) != 0 {
			id.used = true
			peers.setActive(seq, id)
			peers.current, moved = seq, true
			break
		}
	}
	if !moved {
		t.Fatal("no CID to commit")
	}
	current := peers.active[peers.current].cid
	for i := 0; i < 4 && r.responsePending != nil; i++ {
		raw, tuple, err := s.nextMigrationProbe(0, now)
		if err != nil || raw == nil {
			t.Fatal("no probe sent", err)
		}
		if tuple.remote == answered && string(raw[1:1+len(current)]) == string(current) {
			t.Fatal("responder sent the newly committed CID to its own address")
		}
	}
	if r.responsePending != nil || !r.freshCID {
		t.Fatal("responder didn't answer on a CID of its own", r.responsePending != nil, r.freshCID)
	}
}

// TestEvictionSkipsRevokedResponder: an idle responder whose CID the peer
// revoked holds none, so eviction passes it over for one that does.
func TestEvictionSkipsRevokedResponder(t *testing.T) {
	_, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := s.multipath.paths[0].application
	var err error
	if app.migration, err = newMigrationSelection(*app.network); err != nil {
		t.Fatal(err)
	}
	m := app.migration
	peers := s.multipath.path(0).peer
	var held [2]*migrationCandidate
	for i := range held {
		r, err := m.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), uint16(500+i))}, true, true, 1200, now, time.Second)
		if err != nil || r == nil {
			t.Fatal(err)
		}
		seq, ok := peers.reserveMigrationID(r)
		if !ok {
			t.Fatal("no CID")
		}
		r.peerSequence, r.hasPeerSequence = seq, true
		held[i] = r
	}
	stale, holder := held[0], held[1]
	peers.deleteActive(stale.peerSequence) // revoked, as a RetirePriorTo does
	for other, id := range peers.active {
		if other != peers.current && other != holder.peerSequence {
			id.used = true
			peers.setActive(other, id)
		}
	}
	owing, err := m.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 502)}, true, true, 1200, now, time.Second)
	if err != nil || owing == nil {
		t.Fatal(err)
	}
	if err := owing.queueResponse(wire.PathResponseFrame{Data: [8]byte{3}}); err != nil {
		t.Fatal(err)
	}
	want := holder.peerSequence
	raw, _, err := s.nextMigrationProbe(0, now)
	if err != nil {
		t.Fatal(err)
	}
	if !app.ownsProbeResponder(stale) || app.ownsProbeResponder(holder) {
		t.Fatal("evicted the responder holding no CID", app.ownsProbeResponder(stale), app.ownsProbeResponder(holder))
	}
	if raw == nil || owing.peerSequence != want {
		t.Fatal("waiting response not sent on the freed CID", raw != nil, owing.peerSequence, want)
	}
}

// TestEvictionFreesUnsentCIDAtOnce: evicting an idle responder whose
// reservation was never sent frees that CID without a RETIRE, so the
// candidate that needed it reserves it in the same pass.
func TestEvictionFreesUnsentCIDAtOnce(t *testing.T) {
	_, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := s.multipath.paths[0].application
	var err error
	if app.migration, err = newMigrationSelection(*app.network); err != nil {
		t.Fatal(err)
	}
	m := app.migration
	peers := s.multipath.path(0).peer
	idle, err := m.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 500)}, true, true, 1200, now, time.Second)
	if err != nil || idle == nil {
		t.Fatal(err)
	}
	seq, ok := peers.reserveMigrationID(idle)
	if !ok {
		t.Fatal("no CID")
	}
	idle.peerSequence, idle.hasPeerSequence = seq, true
	for other, id := range peers.active {
		if other != peers.current && other != seq {
			id.used = true
			peers.setActive(other, id)
		}
	}
	owing, err := m.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 501)}, true, true, 1200, now, time.Second)
	if err != nil || owing == nil {
		t.Fatal(err)
	}
	if err := owing.queueResponse(wire.PathResponseFrame{Data: [8]byte{2}}); err != nil {
		t.Fatal(err)
	}
	raw, _, err := s.nextMigrationProbe(0, now)
	if err != nil {
		t.Fatal(err)
	}
	if app.ownsProbeResponder(idle) {
		t.Fatal("idle responder not evicted")
	}
	if raw == nil || owing.responsePending != nil || owing.peerSequence != seq {
		t.Fatal("freed CID not reserved in the same pass", raw != nil, owing.peerSequence, seq)
	}
}

// TestPromotedResponderKeepsCredit: a slot candidate taking over a responder
// also takes the anti-amplification credit earned on that tuple, so the
// responses it inherits aren't stranded behind a small nominating packet.
func TestPromotedResponderKeepsCredit(t *testing.T) {
	_, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := s.multipath.paths[0].application
	var err error
	if app.migration, err = newMigrationSelection(*app.network); err != nil {
		t.Fatal(err)
	}
	tuple := pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 500)}
	r, err := app.migration.responder(tuple, true, false, 1200, now, time.Second)
	if err != nil || r == nil {
		t.Fatal(err)
	}
	candidate, err := app.migration.observeAuthenticated(tuple, 20, true, 40, now, time.Second)
	if err != nil || candidate == nil {
		t.Fatal(err)
	}
	if err := r.queueResponse(wire.PathResponseFrame{Data: [8]byte{9}}); err != nil {
		t.Fatal(err)
	}
	s.promoteResponder(0, app, candidate)
	if !candidate.budget.CanSend(3 * 1200) {
		t.Fatal("promotion dropped the responder's credit")
	}
	if candidate.responsePending == nil || candidate.responsePending.Data != [8]byte{9} {
		t.Fatal("promotion dropped the responses the responder owed")
	}
}

// TestFullRespondersAdoptAfterPromotion: with every responder in use, a newer
// probe from a responder's tuple takes the slot. Promoting that responder
// frees a place, so the displaced candidate keeps answering what it owes.
func TestFullRespondersAdoptAfterPromotion(t *testing.T) {
	c, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := s.multipath.paths[0].application
	pn := uint64(5000)
	challenge := func(port uint16) {
		t.Helper()
		pn++
		raw := makePeerPacket(t, c, applicationSpace, pn, wire.PathChallengeFrame{Data: [8]byte{byte(port), byte(pn)}})
		if err := s.handleBoundMultipathPacket(raw, probeServer, netip.AddrPortFrom(probeClient.Addr(), port), now); err != nil {
			t.Fatal(err)
		}
	}
	// Each newer probe displaces the last into a responder, until all are in use.
	for port := uint16(500); port <= 500+maxProbeResponders; port++ {
		challenge(port)
	}
	if len(app.migration.responders) != maxProbeResponders {
		t.Fatal("responders", len(app.migration.responders))
	}
	displaced := app.migration.candidate
	if displaced == nil || displaced.responsePending == nil {
		t.Fatal("slot candidate owes nothing")
	}
	challenge(500)
	if app.migration.candidate == displaced || app.migration.candidate.tuple.remote.Port() != 500 {
		t.Fatal("newer probe didn't take the slot")
	}
	if !app.ownsProbeResponder(displaced) || displaced.responsePending == nil {
		t.Fatal("displaced candidate dropped with responses owed")
	}
}

// TestResponderTupleProcessesCIDFrames: a packet with no fresh challenge on a
// responder's tuple still has its CID frames processed, as on the slot
// candidate's, so a replacement CID sent there isn't lost.
func TestResponderTupleProcessesCIDFrames(t *testing.T) {
	c, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := s.multipath.paths[0].application
	slotTuple := netip.AddrPortFrom(probeClient.Addr(), 600)
	answered := netip.AddrPortFrom(probeClient.Addr(), 500)
	pn := uint64(5000)
	send := func(from netip.AddrPort, frames ...wire.Frame) {
		t.Helper()
		pn++
		raw := makePeerPacket(t, c, applicationSpace, pn, frames...)
		if err := s.handleBoundMultipathPacket(raw, probeServer, from, now); err != nil {
			t.Fatal(err)
		}
	}
	send(answered, wire.PathChallengeFrame{Data: [8]byte{1}})
	send(slotTuple, wire.PathChallengeFrame{Data: [8]byte{2}})
	if app.migration.candidate == nil || app.migration.candidate.tuple.remote != slotTuple || len(app.migration.responders) != 1 {
		t.Fatal("setup: no responder beside the slot")
	}
	peers := s.multipath.path(0).peer
	seq := uint64(0)
	for active := range peers.active {
		seq = max(seq, active)
	}
	seq++
	var r *migrationCandidate
	for _, candidate := range app.migration.responders {
		r = candidate
	}
	r.budget.credit = 0
	send(answered, wire.NewConnectionIDFrame{Sequence: seq, ConnectionID: []byte("fresh-cid"), StatelessResetToken: [16]byte{7}})
	if _, ok := peers.active[seq]; !ok {
		t.Fatal("NEW_CONNECTION_ID on a responder's tuple ignored")
	}
	if !r.budget.CanSend(1) {
		t.Fatal("packet on a responder's tuple earned no credit")
	}
}

// TestNominationOnOldDCIDKeepsResponderCID: a tuple probed on a fresh DCID and
// then nominated on one the established tuple already saw still hands the
// responder's CID to the new candidate, instead of retiring it under the
// response it carried.
func TestNominationOnOldDCIDKeepsResponderCID(t *testing.T) {
	c, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	var candidates []*migrationCandidate
	for i := range 2 {
		candidate, err := c.prepareLocalPathProbe(0, netip.AddrPortFrom(probeClient.Addr(), uint16(500+i)), now)
		if err != nil {
			t.Fatal(err)
		}
		candidates = append(candidates, candidate)
	}
	now = exchangeProbes(t, c, s, now, 500*time.Millisecond, allValidated(candidates))
	app := s.multipath.paths[0].application
	target := candidates[0].tuple.local
	var answered *migrationCandidate
	for _, r := range app.migration.responders {
		if r.tuple.remote == target {
			answered = r
		}
	}
	if answered == nil || !answered.hasPeerSequence {
		t.Fatal("no responder holding a CID for the first probe")
	}
	spent := answered.peerSequence
	// PING on the established DCID nominates the answered tuple.
	raw := makePeerPacket(t, c, applicationSpace, 1<<20, wire.PingFrame{})
	if err := s.handleBoundMultipathPacket(raw, probeServer, target, now); err != nil {
		t.Fatal(err)
	}
	candidate := app.migration.candidate
	if candidate == nil || candidate.tuple.remote != target {
		t.Fatal("nomination took no candidate")
	}
	if !candidate.hasPeerSequence || candidate.peerSequence != spent || !candidate.freshCID {
		t.Fatal("responder's CID not handed over", candidate.hasPeerSequence, candidate.peerSequence, spent)
	}
	if _, _, err := s.nextMigrationProbe(0, now); err != nil {
		t.Fatal(err)
	}
	if peer, ok := s.multipath.path(0).peer.active[spent]; !ok || peer.reservation != candidate {
		t.Fatal("responder's CID retired under its response")
	}
}
