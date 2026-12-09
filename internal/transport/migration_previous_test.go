package transport

import (
	"bytes"
	"net/netip"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// commitRebinding moves the fixture's path from f.old to f.newer through a
// full validation, and returns the probe of the previous path it starts.
func (f *provisionalFixture) commitRebinding() *migrationCandidate {
	f.t.Helper()
	return f.commitRebindingWith(nil)
}

// commitRebindingWith is commitRebinding, calling before just before the
// committing packet arrives.
func (f *provisionalFixture) commitRebindingWith(before func()) *migrationCandidate {
	f.t.Helper()
	f.send(f.old, wire.PingFrame{})
	f.send(f.newer, wire.PingFrame{})
	// Credit enough for a full-size challenge (RFC 9000 §8.2.1).
	for range 4 {
		f.send(f.newer)
	}
	var challenge *wire.PathChallengeFrame
	for range 8 {
		raw, tuple, err := f.server.nextMigrationProbe(1, f.now)
		if err != nil {
			f.t.Fatal(err)
		}
		if raw == nil {
			break
		}
		decoded, err := f.client.decodeMultipathPacket(raw, f.now)
		if err != nil || decoded == nil {
			f.t.Fatal(err)
		}
		for _, fr := range decoded.frames {
			if c, ok := fr.(wire.PathChallengeFrame); ok && tuple.remote == f.newer {
				challenge = &c
			}
		}
		if challenge != nil {
			break
		}
	}
	if challenge == nil {
		f.t.Fatal("no challenge to the new address")
	}
	if before != nil {
		before()
	}
	f.send(f.newer, wire.PathResponseFrame{Data: challenge.Data}, wire.PingFrame{})
	if f.a.network.remote != f.newer || f.a.migration.provisional != nil {
		f.t.Fatal("rebinding not committed", f.a.network.remote, f.a.migration.provisional != nil, f.a.migration.candidate != nil && f.a.migration.candidate.validation.state == PathValidated)
	}
	return f.a.migration.previous
}

// previousProbe returns the next migration datagram, which must be the
// previous-path probe: a full-size PATH_CHALLENGE to f.old on cid.
func (f *provisionalFixture) previousProbe(cid []byte) (wire.PathChallengeFrame, uint64) {
	f.t.Helper()
	// A candidate's probes and responders' answers go first.
	var raw []byte
	var tuple pathTuple
	for range 8 {
		var err error
		raw, tuple, err = f.server.nextMigrationProbe(1, f.now)
		if err != nil || raw == nil {
			f.t.Fatal("no probe", err)
		}
		if tuple.remote == f.old {
			break
		}
	}
	if tuple.remote != f.old || len(raw) != minimumQUICMTU {
		f.t.Fatal("probe", tuple, len(raw))
	}
	if string(raw[1:1+len(cid)]) != string(cid) {
		f.t.Fatal("probe not on the old tuple's CID")
	}
	pn := f.a.migration.previousPN
	decoded, err := f.client.decodeMultipathPacket(raw, f.now)
	if err != nil || decoded == nil {
		f.t.Fatal(err)
	}
	challenge, ok := decoded.frames[0].(wire.PathChallengeFrame)
	if !ok {
		f.t.Fatal("not a challenge", decoded.frames)
	}
	return challenge, pn
}

// After a peer's migration commits, the server challenges the tuple the peer
// left (RFC 9000 §9.3.3), with a full-size probe on the CID the peer used
// there. The probe is off the path's books: it isn't in flight, takes no
// ledger slot, isn't held back by the window or pacer, and an ACK of it
// reports nothing. A response on any path ends it; without one it ends after
// three PTOs; it never moves the connection.
func TestRebindingChallengesPreviousPath(t *testing.T) {
	t.Run("off-the-books", func(t *testing.T) {
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		probe := f.commitRebinding()
		if probe == nil || probe.tuple.remote != f.old {
			t.Fatal("no probe of the previous path")
		}
		if deadline := f.server.multipathPathsDeadline(); deadline.IsZero() || deadline.After(probe.validation.expires) {
			t.Fatal("the probe arms no timer", deadline)
		}
		flight, outstanding := f.a.sent.BytesInFlight, f.a.sent.Outstanding(recovery.Application)
		// A window with no room holds ordinary packets back, not this one.
		const full = 1 << 40
		f.a.sent.BytesInFlight = full
		challenge, pn := f.previousProbe(cid)
		if f.a.sent.BytesInFlight != full || f.a.sent.Outstanding(recovery.Application) != outstanding {
			t.Fatal("probe on the path's books", f.a.sent.BytesInFlight, f.a.sent.Outstanding(recovery.Application), outstanding)
		}
		f.a.sent.BytesInFlight = flight
		// Its ACK, alone, is accepted and changes nothing of the path's.
		f.send(f.newer, wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}})
		if f.a.sent.BytesInFlight != flight || f.a.sent.Outstanding(recovery.Application) != outstanding {
			t.Fatal("the probe's ACK changed the path's books")
		}
		f.send(f.old, wire.PathResponseFrame{Data: challenge.Data})
		if f.a.migration.previous != nil {
			t.Fatal("response didn't end the probe")
		}
		if f.a.network.remote != f.newer {
			t.Fatal("a probing response moved the connection")
		}
	})
	t.Run("answer-elsewhere", func(t *testing.T) {
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		f.commitRebinding()
		challenge, _ := f.previousProbe(cid)
		f.send(f.newer, wire.PathResponseFrame{Data: challenge.Data})
		if f.a.migration.previous != nil {
			t.Fatal("a response on another path didn't end the probe (§8.2.3)")
		}
	})
	t.Run("answer-other-path-id", func(t *testing.T) {
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		f.commitRebinding()
		challenge, _ := f.previousProbe(cid)
		if err := f.server.receiveMigrationResponse(0, wire.PathResponseFrame{Data: challenge.Data}, f.now); err != nil {
			t.Fatal(err)
		}
		if f.a.migration.previous != nil {
			t.Fatal("a response under another path ID didn't end the probe")
		}
	})
	t.Run("answer-path-zero-unknown-tuple", func(t *testing.T) {
		// Under path ID 0, from a tuple path 0 doesn't know, in a packet
		// that admits no candidate.
		f := newProvisionalFixture(t)
		if err := f.server.bindPreparedPath(0, f.local, netip.MustParseAddrPort("192.0.2.1:500")); err != nil {
			t.Fatal(err)
		}
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		f.commitRebinding()
		challenge, _ := f.previousProbe(cid)
		var payload []byte
		payload, _ = (wire.PathResponseFrame{Data: challenge.Data}).Append(payload)
		payload = append(payload, make([]byte, 100)...)
		zero := f.client.multipath.paths[0]
		raw := sealPathPayload(t, f.client.writeKeys(applicationSpace), zero.peer.active[zero.peer.current].cid, 0, 1000, payload)
		if err := f.server.handleBoundMultipathPacket(raw, f.local, netip.MustParseAddrPort("192.0.2.1:447"), f.now); err != nil {
			t.Fatal(err)
		}
		if f.a.migration.previous != nil {
			t.Fatal("a path-0 response from an unknown tuple didn't end path 1's probe")
		}
	})
	t.Run("expire", func(t *testing.T) {
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		probe := f.commitRebinding()
		f.previousProbe(cid)
		if f.a.migration.previousDue(f.now) {
			t.Fatal("due again before its retry time")
		}
		f.now = probe.validation.next
		if !f.a.migration.previousDue(f.now) {
			t.Fatal("not due at its retry time")
		}
		f.previousProbe(cid)
		f.now = probe.validation.expires
		if err := f.server.expireMultipathPaths(f.now); err != nil {
			t.Fatal(err)
		}
		if f.a.migration.previous != nil || f.a.migration.previousDue(f.now) {
			t.Fatal("probe outlived its three PTOs")
		}
		if f.a.network.remote != f.newer {
			t.Fatal("expiry moved the connection")
		}
	})
	t.Run("cid-retired", func(t *testing.T) {
		f := newProvisionalFixture(t)
		probe := f.commitRebinding()
		f.server.multipath.paths[1].peer.deleteActive(probe.reuseSequence)
		if raw, _, err := f.server.nextMigrationProbe(1, f.now); err != nil || raw != nil {
			t.Fatal("probe sent on a retired CID", err)
		}
		if f.a.migration.previous != nil {
			t.Fatal("probe kept after its CID was retired")
		}
	})
	t.Run("cid-rotated-at-commit", func(t *testing.T) {
		// The committing packet may rotate the path's current peer CID,
		// as CID control frames in it can: the probe keeps the one the peer
		// used on the old tuple.
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		f.commitRebindingWith(func() {
			// Any other CID: the fixture's current one may be the highest.
			for seq, id := range state.peer.active {
				if seq != state.peer.current && id.reservation == nil {
					state.peer.current = seq
					return
				}
			}
			t.Fatal("no other peer CID")
		})
		if string(state.peer.active[state.peer.current].cid) == string(cid) {
			t.Fatal("CID not rotated")
		}
		f.previousProbe(cid)
	})
	t.Run("write-error", func(t *testing.T) {
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		f.commitRebinding()
		f.previousProbe(cid)
		out := &Outbound{Conn: f.server, Local: f.local, Peer: f.old, previous: f.server.outboundPrevious(1, pathTuple{f.local, f.old})}
		if out.previous == nil {
			t.Fatal("probe datagram not recognized")
		}
		(&ServerEndpoint{}).HandleWriteError(out, syscall.ENETUNREACH, f.now)
		if f.a.migration.previous != nil || f.server.closed {
			t.Fatal("write error didn't end just the probe")
		}
	})
	t.Run("responder-not-probe", func(t *testing.T) {
		// A datagram to the old tuple that isn't the probe's latest packet,
		// a responder's, isn't taken for it.
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		f.commitRebinding()
		if f.server.outboundPrevious(1, pathTuple{f.local, f.old}) != nil {
			t.Fatal("a probe that sent nothing recognized")
		}
		f.previousProbe(cid)
		f.a.space.nextPN++ // a later packet, as a responder's to that tuple
		if f.server.outboundPrevious(1, pathTuple{f.local, f.old}) != nil {
			t.Fatal("a later packet taken for the probe")
		}
	})
	t.Run("fresh-cid", func(t *testing.T) {
		// A move on a CID the peer hadn't used is probed too (§9.3.3): on
		// the CID the path used on the tuple it left, whose retirement the
		// probe holds back. Each move restarts the check.
		f := newProvisionalFixture(t)
		if f.commitRebinding() == nil {
			t.Fatal("no probe after the first move")
		}
		third := netip.MustParseAddrPort("192.0.2.1:446")
		f.send(f.newer, wire.PingFrame{})
		f.send(third, wire.PingFrame{})
		candidate := f.a.migration.candidate
		if candidate == nil || candidate.tuple.remote != third {
			t.Fatal("no candidate for the second move")
		}
		// A fresh-CID move validated before sending moved there: the commit
		// isn't of a provisional move, and sending goes back meanwhile.
		candidate.freshCID = true
		candidate.validation.state = PathValidated
		candidate.budget.Validate()
		f.server.settlePeerAddress(1, f.a, f.now)
		if f.a.migration.provisional != nil || f.a.network.remote != f.newer {
			t.Fatal("still provisional")
		}
		peers := f.server.multipath.paths[1].peer
		seq, ok := peers.reserveMigrationID(candidate)
		if !ok {
			t.Fatal("no spare peer CID")
		}
		candidate.peerSequence, candidate.hasPeerSequence = seq, true
		peers.sentMigrationID(candidate, seq)
		oldSequence := peers.current
		oldCID := peers.active[oldSequence].cid
		earlier := f.a.migration.previous
		committed, err := f.server.commitPeerRebinding(1, candidate, f.now)
		if err != nil || !committed {
			t.Fatal("fresh-CID move", committed, err)
		}
		probe := f.a.migration.previous
		if probe == nil || probe == earlier || probe.tuple.remote != f.newer || probe.reuseSequence != oldSequence {
			t.Fatal("no probe of the tuple a fresh-CID move left, on its CID")
		}
		if id, ok := peers.active[oldSequence]; !ok || id.reservation != probe {
			t.Fatal("the probe doesn't hold the old CID's reservation")
		}
		// The sweep leaves it while the probe runs...
		if err := f.server.retireMigrationReservations(1, nil); err != nil {
			t.Fatal(err)
		}
		if _, ok := peers.active[oldSequence]; !ok {
			t.Fatal("the probe's CID retired under it")
		}
		f.old = f.newer
		f.previousProbe(oldCID)
		// ...and retires it once the probe is answered.
		f.a.migration.previous = nil
		if err := f.server.retireMigrationReservations(1, nil); err != nil {
			t.Fatal(err)
		}
		if _, ok := peers.active[oldSequence]; ok {
			t.Fatal("the old CID outlived its probe")
		}
	})
	t.Run("marks-cid-sent", func(t *testing.T) {
		// The probe's CID, sent to the old address, is linked to it: marked
		// sent, so it is retired, never freed for another address (§9.5).
		f := newProvisionalFixture(t)
		probe := f.commitRebinding()
		peers := f.server.multipath.paths[1].peer
		id := peers.active[probe.reuseSequence]
		id.used = false
		peers.setActive(probe.reuseSequence, id)
		for range 4 {
			raw, tuple, err := f.server.nextMigrationProbe(1, f.now)
			if err != nil {
				t.Fatal(err)
			}
			if raw != nil && tuple == probe.tuple {
				break
			}
		}
		if !peers.active[probe.reuseSequence].used {
			t.Fatal("the probe's CID isn't marked sent")
		}
	})
	t.Run("fresh-cid-retired-in-commit", func(t *testing.T) {
		// The committing packet's retire_prior_to retires the CID the old
		// tuple used: the peer has left it for good, and no probe starts.
		// Probing on the unused CID current moved to would send it to the
		// old tuple and then free it for a new one (§9.5).
		// The candidate's CID must outlive the retire_prior_to below, so it
		// takes a spare above the old one. The fixture's earlier move picks
		// CIDs in map order, so build fixtures until one has such a spare.
		var (
			f              *provisionalFixture
			peers          *peerIDs
			usedOnOld, seq uint64
			found          bool
		)
		for range 50 {
			f = newProvisionalFixture(t)
			f.commitRebinding()
			peers = f.server.multipath.paths[1].peer
			usedOnOld = peers.current
			for s, id := range peers.active {
				if s > usedOnOld && !id.used && id.reservation == nil && (!found || s < seq) {
					seq, found = s, true
				}
			}
			if found {
				break
			}
		}
		if !found {
			t.Fatal("no spare above the old CID")
		}
		candidate, err := newMigrationCandidate(pathTuple{f.local, netip.MustParseAddrPort("192.0.2.1:446")}, 1200, f.now, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		candidate.freshCID = true
		f.a.migration.candidate = candidate
		f.a.migration.candidateNominated = true
		candidate.validation.state = PathValidated
		candidate.budget.Validate()

		id := peers.active[seq]
		id.reservation = candidate
		peers.setActive(seq, id)
		peers.reserved = true
		candidate.peerSequence, candidate.hasPeerSequence = seq, true
		peers.sentMigrationID(candidate, seq)
		var highest uint64
		for s := range peers.active {
			highest = max(highest, s)
		}
		if _, err := peers.addPath(wire.PathNewConnectionIDFrame{PathID: 1, NewConnectionIDFrame: wire.NewConnectionIDFrame{Sequence: highest + 1, RetirePriorTo: usedOnOld + 1, ConnectionID: []byte{9, 9, 9, 9, 9, 9, 9, 9}, StatelessResetToken: [16]byte{9}}}); err != nil {
			t.Fatal(err)
		}
		if ok, err := f.server.commitPeerRebinding(1, candidate, f.now); !ok || err != nil {
			t.Fatal("commit", ok, err)
		}
		if p := f.a.migration.previous; p != nil {
			t.Fatal("probed on a CID the old tuple never used", p.reuseSequence, usedOnOld)
		}
	})
	t.Run("fresh-cid-lost-reservation", func(t *testing.T) {
		// A probe after a fresh-CID move that loses its CID's reservation
		// stops: the CID may now be bound for another address.
		f := newProvisionalFixture(t)
		f.commitRebinding()
		probe := f.a.migration.previous
		probe.freshCID = true // claims a reservation it doesn't hold
		for range 4 {
			if _, tuple, err := f.server.nextMigrationProbe(1, f.now); err != nil {
				t.Fatal(err)
			} else if tuple.remote == f.old && f.a.migration.previous == probe {
				t.Fatal("probe sent without holding its CID")
			}
		}
		if f.a.migration.previous == probe {
			t.Fatal("probe kept after losing its CID")
		}
	})
	t.Run("fresh-cid-yields-to-candidate", func(t *testing.T) {
		// Through the candidate's own probe: with every spare CID held by
		// the previous-path probe, the candidate's reservation fails and the
		// probe yields.
		f := newProvisionalFixture(t)
		f.commitRebinding()
		peers := f.server.multipath.paths[1].peer
		probe := &migrationCandidate{}
		f.a.migration.previous = probe
		for seq, id := range peers.active {
			if seq != peers.current && id.reservation == nil {
				id.reservation, id.used = probe, true
				peers.setActive(seq, id)
			}
		}
		peers.reserved = true
		// A fresh-CID candidate, installed directly: a packet from a new
		// port would switch sending provisionally and restart the check.
		candidate, err := newMigrationCandidate(pathTuple{f.local, netip.MustParseAddrPort("192.0.2.1:446")}, 1200, f.now, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		candidate.freshCID = true
		f.a.migration.candidate = candidate
		for range 4 {
			if _, _, err := f.server.nextMigrationProbe(1, f.now); err != nil {
				t.Fatal(err)
			}
		}
		if f.a.migration.previous == probe {
			t.Fatal("the probe kept every CID from a migration short of one")
		}
	})
	t.Run("fresh-cid-yields", func(t *testing.T) {
		// A migration short of CIDs takes precedence: the probe yields the
		// old CID to the sweep, so the peer can replace it.
		f := newProvisionalFixture(t)
		f.commitRebinding()
		peers := f.server.multipath.paths[1].peer
		probe := &migrationCandidate{}
		f.a.migration.previous = probe
		var held uint64
		for seq, id := range peers.active {
			if seq != peers.current {
				id.reservation, id.used = probe, true // sent on the old path
				peers.setActive(seq, id)
				peers.reserved = true
				held = seq
				break
			}
		}
		if !f.a.migration.yieldPrevious(peers) || f.a.migration.previous != nil {
			t.Fatal("probe holding a CID didn't yield")
		}
		if err := f.server.retireMigrationReservations(1, nil); err != nil {
			t.Fatal(err)
		}
		if _, ok := peers.active[held]; ok {
			t.Fatal("yielded CID not retired")
		}
	})
	t.Run("migrate-back", func(t *testing.T) {
		// The genuine peer answers on the path it never left, with a
		// non-probing packet: the connection goes back there (§9.3.3).
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		f.commitRebinding()
		challenge, _ := f.previousProbe(cid)
		answered := f.a.migration.previous
		f.send(f.old, wire.PathResponseFrame{Data: challenge.Data}, wire.PingFrame{})
		if f.a.network.remote != f.old {
			t.Fatal("the genuine peer's answer didn't bring the connection back")
		}
		// Going back is itself a move: it ends the answered probe and starts
		// one of the address it leaves.
		if p := f.a.migration.previous; p == answered || (p != nil && p.tuple.remote != f.newer) {
			t.Fatal("answered probe kept, or the new one is of the wrong tuple")
		}
	})
	t.Run("provisional-switch", func(t *testing.T) {
		// Sending moves to a new port before validation: the check of the
		// address it left starts then, not at a commit that may never come,
		// and the commit keeps it.
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		if f.a.migration.provisional == nil {
			t.Fatal("not provisional")
		}
		probe := f.a.migration.previous
		if probe == nil || probe.tuple.remote != f.old {
			t.Fatal("no check of the address provisional sending left")
		}
		f.previousProbe(cid)
		if f.commitRebinding() != probe {
			t.Fatal("the commit restarted the check")
		}
	})
	t.Run("answered-before-commit", func(t *testing.T) {
		// A check the provisional switch started and the peer answered isn't
		// started again by the commit: sending moves no further.
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		challenge, _ := f.previousProbe(cid)
		f.send(f.newer, wire.PathResponseFrame{Data: challenge.Data})
		if f.a.migration.previous != nil {
			t.Fatal("answer didn't end the check")
		}
		candidate := f.a.migration.candidate
		if f.a.migration.provisional != candidate {
			t.Fatal("not provisional")
		}
		candidate.validation.state = PathValidated
		candidate.budget.Validate()
		committed, err := f.server.commitPeerRebinding(1, candidate, f.now)
		if err != nil || !committed {
			t.Fatal("commit", committed, err)
		}
		if f.a.migration.previous != nil {
			t.Fatal("the commit restarted an answered check")
		}
	})
	t.Run("answer-while-revalidating", func(t *testing.T) {
		// The path revalidates, as an MTU fallback has it: an answer from
		// the old tuple still ends the probe.
		f := newProvisionalFixture(t)
		state := f.server.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		f.commitRebinding()
		challenge, _ := f.previousProbe(cid)
		f.a.validation.state = PathValidating
		f.send(f.old, wire.PathResponseFrame{Data: challenge.Data})
		if f.a.migration.previous != nil {
			t.Fatal("an answer during revalidation didn't end the probe")
		}
	})
	t.Run("replaced", func(t *testing.T) {
		// Each migration restarts the check: a later one replaces the probe.
		f := newProvisionalFixture(t)
		first := f.commitRebinding()
		third := netip.MustParseAddrPort("192.0.2.1:446")
		f.old, f.newer = f.newer, third
		second := f.commitRebinding()
		if second == nil || second == first || second.tuple.remote != f.old {
			t.Fatal("probe not replaced by the later migration's")
		}
	})
}

// A due previous-path probe ends a GSO batch before the packet after it is
// built: the probe would be next, and to another address.
func TestBatchEndsBeforePreviousProbe(t *testing.T) {
	c, _, e := batchTestPair(t, wire.Version1, true)
	c.config.allowCandidateMigration = true
	app := c.batchPath()
	openWindow(c)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, bytes.Repeat([]byte{7}, 8000), true)
	now := time.Unix(101, 0)
	first, err := e.NextDatagram(now)
	if err != nil || first == nil || !e.batchable(first) {
		t.Fatal("no batchable packet", err)
	}
	old := pathTuple{app.network.local, netip.AddrPortFrom(app.network.remote.Addr(), app.network.remote.Port()+1)}
	if app.migration, err = app.space.migrationSelection(*app.network); err != nil {
		t.Fatal(err)
	}
	if err := c.probePreviousPath(app, old, c.multipath.path(0).peer.current, now); err != nil {
		t.Fatal(err)
	}
	c.batch = batchConstraint{open: true, segment: len(first.Data), ecn: first.ECN}
	next := app.space.nextPN
	data, err := e.nextBatchPacket(c, first, now, nil)
	if err != nil || data != nil || app.space.nextPN != next || c.closed {
		t.Fatal("a batch went on past a due probe", len(data), err)
	}
}

// With writes queued, a due previous-path probe waits for them to settle
// (the drain barrier), as other probes do: a queued write's error would
// remove the connection, where the probe's own ends only the probe. Once
// the queue drains, the probe goes, written inline.
func TestDrainBarrierHoldsPreviousProbe(t *testing.T) {
	c, _, e := batchTestPair(t, wire.Version1, true)
	c.config.allowCandidateMigration = true
	app := c.batchPath()
	openWindow(c)
	now := time.Unix(101, 0)
	old := pathTuple{app.network.local, netip.AddrPortFrom(app.network.remote.Addr(), app.network.remote.Port()+1)}
	var err error
	if app.migration, err = app.space.migrationSelection(*app.network); err != nil {
		t.Fatal(err)
	}
	if err := c.probePreviousPath(app, old, c.multipath.path(0).peer.current, now); err != nil {
		t.Fatal(err)
	}
	if !c.probesHeldSoon(now) {
		t.Fatal("a due probe doesn't keep batches inline")
	}
	c.queuedWrites = 1
	out, err := e.NextDatagram(now)
	if err != nil || (out != nil && out.Peer == old.remote) {
		t.Fatal("probe built behind queued writes", err)
	}

	c.queuedWrites = 0
	out, err = e.NextDatagram(now)
	if err != nil || out == nil || out.Peer != old.remote || out.previous == nil {
		t.Fatal("probe not sent once the queue drained", err)
	}
	// Held at its retry time, it arms no elapsed timer to spin on: the
	// writer wakes the owner when the queue drains.
	now = app.migration.previous.validation.next
	c.queuedWrites = 1
	if d := c.multipathPathsDeadline(); !d.IsZero() && !d.After(now) {
		t.Fatal("a held retry keeps an elapsed deadline", d)
	}
	c.queuedWrites = 0
	if d := c.multipathPathsDeadline(); d.IsZero() || d.After(now) {
		t.Fatal("the retry's deadline didn't return once the queue drained", d)
	}
}
