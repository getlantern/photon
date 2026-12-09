package transport

import (
	"fmt"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// With RotatePeerIDs, each end moves off the peer CID its handshake exposed
// in its first send after confirmation, and the pair keeps working on the
// new CIDs. Without it, nothing rotates.
func TestPeerIDRotatesAfterHandshake(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		client, server := testPair(t, 1)
		client.config.RotatePeerIDs, server.config.RotatePeerIDs = enabled, enabled
		drivePair(t, client, server, false, false)
		drivePair(t, client, server, true, false)
		rotated := client.peerIDs.current != 0 && server.peerIDs.current != 0
		if rotated != enabled {
			t.Fatal("rotation after the handshake", enabled, client.peerIDs.current, server.peerIDs.current)
		}
		if !server.localIDs.accept(client.peerCID) || !client.localIDs.accept(server.peerCID) {
			t.Fatal("rotated CID not routed", enabled)
		}
		if enabled && (client.peerRotationAt < client.sentTotals.packets+peerRotationPackets/2-64 || client.peerRotationAt > client.sentTotals.packets+3*peerRotationPackets/2) {
			t.Fatal("next rotation not 5,000 to 15,000 packets out", client.peerRotationAt, client.sentTotals.packets)
		}
	}
}

// A later rotation, once due, goes ahead only with two spare peer CIDs left,
// so a migration probe still has one, and not while a migration is under
// way on the primary path; otherwise it waits and tries again.
func TestPeerIDRotationKeepsASpare(t *testing.T) {
	params := wire.DefaultTransportParameters()
	params.ActiveConnectionIDLimit = 8
	client, server := testPair(t, 1, params)
	client.config.RotatePeerIDs = true
	drivePair(t, client, server, false, false)
	drivePair(t, client, server, true, false)
	first := client.peerIDs.current
	if first == 0 {
		t.Fatal("no rotation after the handshake")
	}
	// Due now: rotate, and the pair carries on.
	client.peerRotationAt = client.sentTotals.packets
	if spare := client.peerIDs.spare(); spare < 2 {
		t.Fatal("peer issued too few CIDs to test", spare)
	}
	client.maybeRotatePeerID()
	if client.peerIDs.current == first {
		t.Fatal("due rotation with two spares didn't happen")
	}
	drivePair(t, client, server, true, false)
	// Reserve all but one spare: a due rotation waits.
	second := client.peerIDs.current
	reserved := &migrationCandidate{}
	for seq, id := range client.peerIDs.active {
		if client.peerIDs.spare() <= 1 {
			break
		}
		if seq > client.peerIDs.current && !id.used && id.reservation == nil {
			id.reservation = reserved
			client.peerIDs.active[seq] = id
		}
	}
	client.peerRotationAt = client.sentTotals.packets
	client.maybeRotatePeerID()
	if client.peerIDs.current != second || client.peerRotationAt != client.sentTotals.packets+peerRotationRetry {
		t.Fatal("rotated down to its last spare", client.peerIDs.current, second)
	}
}

// A local migration's staged candidate doesn't hold rotation back: its
// reserved CID survives the rotation, unretired.
func TestPeerIDRotationKeepsLocalReservation(t *testing.T) {
	params := wire.DefaultTransportParameters()
	params.ActiveConnectionIDLimit = 8
	c, server := testPair(t, 1, params)
	drivePair(t, c, server, false, false)
	drivePair(t, c, server, true, false)
	c.config.RotatePeerIDs = true
	candidate := &migrationCandidate{}
	seq, ok := c.peerIDs.reserveMigrationID(candidate)
	if !ok {
		t.Fatal("no CID to reserve")
	}
	reserved := c.peerIDs.active[seq].cid
	// Another spare for the rotation itself, after the reserved one.
	if c.peerIDs.spare() < 1 {
		t.Fatal("no spare left after the reservation")
	}
	before := c.peerIDs.current
	c.peerRotationAt = c.sentTotals.packets
	c.maybeRotatePeerID()
	if c.peerIDs.current == before {
		t.Fatal("a staged local candidate held rotation back")
	}
	if id, ok := c.peerIDs.active[seq]; !ok || id.reservation != candidate || string(id.cid) != string(reserved) {
		t.Fatal("rotation retired the staged candidate's CID")
	}
}

// Until the first rotation, a rotation that can't happen yet is tried again
// on the next packet, not 64 later: a peer such as quic-go may send its CIDs
// only after confirmation. Once one is spare, the next check rotates.
func TestPeerIDFirstRotationTriesEveryPacket(t *testing.T) {
	client, server := testPair(t, 1)
	drivePair(t, client, server, false, false)
	server.config.RotatePeerIDs = true
	if server.peerIDs.current != 0 {
		t.Fatal("already rotated")
	}
	// Hide the spares, as when the peer's CIDs haven't arrived yet.
	saved := server.peerIDs.active
	server.peerIDs.active = map[uint64]peerID{0: saved[0]}
	server.peerRotationAt = 0
	server.maybeRotatePeerID()
	if server.peerRotationAt != server.sentTotals.packets || server.peerIDs.current != 0 {
		t.Fatal("first rotation deferred past the next packet", server.peerRotationAt, server.sentTotals.packets)
	}
	server.peerIDs.active = saved
	server.maybeRotatePeerID()
	if server.peerIDs.current == 0 {
		t.Fatal("no rotation once a spare arrived")
	}
}

// Each kind of migration on the primary path holds a due rotation back: a
// peer's candidate, provisional sending, the previous-path probe, a
// responder; so does a network owner not yet activated.
func TestPeerIDRotationWaitsForPeerMigration(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(c *Conn, m *migrationSelection)
	}{
		{"candidate", func(_ *Conn, m *migrationSelection) { m.candidate = &migrationCandidate{} }},
		{"provisional", func(_ *Conn, m *migrationSelection) { m.provisional = &migrationCandidate{} }},
		{"previous", func(_ *Conn, m *migrationSelection) { m.previous = &migrationCandidate{} }},
		{"responder", func(_ *Conn, m *migrationSelection) { m.responders = []*migrationCandidate{{}} }},
		{"owner-pending", func(c *Conn, _ *migrationSelection) { c.ownerPending = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := sendingPathPair(t, 1)
			c.config.RotatePeerIDs = true
			app := c.multipath.path(0).application
			m, err := newMigrationSelection(pathTuple{netip.MustParseAddrPort("192.0.2.1:1"), netip.MustParseAddrPort("192.0.2.2:2")})
			if err != nil {
				t.Fatal(err)
			}
			app.migration = m
			tc.set(c, m)
			if c.peerIDs.current != 0 || c.peerIDs.spare() < 1 {
				t.Fatal("no first rotation to test")
			}
			c.peerRotationAt = c.sentTotals.packets
			c.maybeRotatePeerID()
			if c.peerIDs.current != 0 {
				t.Fatal("rotated during", tc.name)
			}
		})
	}
}

// A connection whose peer CIDs are zero-length can never rotate: it stops
// checking.
func TestPeerIDRotationGivesUpWithoutCIDs(t *testing.T) {
	client, server := testPair(t, 1)
	client.config.RotatePeerIDs = true
	drivePair(t, client, server, false, false)
	id := client.peerIDs.active[client.peerIDs.current]
	id.cid = nil
	client.peerIDs.active[client.peerIDs.current] = id
	client.peerRotationAt = 0
	client.maybeRotatePeerID()
	if client.peerRotationAt != ^uint64(0) {
		t.Fatal("kept checking without CIDs", client.peerRotationAt)
	}
}

// keptFixture is a peerIDs with sequences 0..n-1 active, current 0, and
// sequence 1 reserved for a migration.
func keptFixture(t *testing.T, n int) (*peerIDs, *migrationCandidate) {
	t.Helper()
	p := newPeerIDs([]byte("cid-0000"), 64)
	for seq := 1; seq < n; seq++ {
		if _, err := p.add(wire.NewConnectionIDFrame{Sequence: uint64(seq), ConnectionID: []byte(fmt.Sprintf("cid-%04d", seq)), StatelessResetToken: [16]byte{byte(seq)}}); err != nil {
			t.Fatal(err)
		}
	}
	candidate := &migrationCandidate{}
	seq, ok := p.reserveMigrationID(candidate)
	if !ok || seq != 1 {
		t.Fatal("reservation", seq, ok)
	}
	return p, candidate
}

// A reservation held through any number of rotations stays live, and the
// tombstones stay empty: the floor rises past it each time, so rotation
// never runs out of room and the reservation can still be retired.
func TestRotationKeepsReservationBounded(t *testing.T) {
	p, candidate := keptFixture(t, 3)
	next := uint64(3)
	for range 5000 {
		if _, err := p.add(wire.NewConnectionIDFrame{Sequence: next, ConnectionID: []byte(fmt.Sprintf("c%07d", next)), StatelessResetToken: [16]byte{byte(next), byte(next >> 8)}}); err != nil {
			t.Fatal(err)
		}
		next++
		if _, err := p.rotate(); err != nil {
			t.Fatal("rotation", next, err)
		}
		if len(p.retired) != 0 {
			t.Fatal("tombstones grew", len(p.retired))
		}
	}
	if id, ok := p.active[1]; !ok || id.reservation != candidate || !p.isKept(1) || p.retireBefore <= 1 {
		t.Fatal("reservation not kept below the floor", ok, p.retireBefore)
	}
	// Spent, it is retired without a tombstone, below the floor.
	id := p.active[1]
	id.used = true
	p.setActive(1, id)
	if err := p.retireReserved(candidate, 1); err != nil {
		t.Fatal("retiring the kept reservation", err)
	}
	if _, ok := p.active[1]; ok || p.isKept(1) || len(p.retired) != 0 {
		t.Fatal("kept reservation not retired cleanly")
	}
}

// A kept reservation cancelled before it was ever sent is retired too, not
// left active below the floor where it could never serve as a spare.
func TestRotationCancelledKeptReservationRetires(t *testing.T) {
	p, candidate := keptFixture(t, 4)
	if _, err := p.rotate(); err != nil {
		t.Fatal(err)
	}
	if !p.isKept(1) {
		t.Fatal("reservation not kept")
	}
	if !p.cancelMigrationID(candidate, 1) {
		t.Fatal("cancelled kept reservation not marked for retirement")
	}
	if err := p.retireReserved(candidate, 1); err != nil {
		t.Fatal("retiring it", err)
	}
	if _, ok := p.active[1]; ok {
		t.Fatal("orphan left active")
	}
}

// A retransmitted NEW_CONNECTION_ID for a sequence rotation retired is
// answered again, not revived; one for a kept reservation leaves it live;
// a retire_prior_to above the kept reservation revokes it, as RFC 9000
// requires.
func TestRotationRetransmissionsAndRetirePriorTo(t *testing.T) {
	p, candidate := keptFixture(t, 4)
	if _, err := p.rotate(); err != nil {
		t.Fatal(err)
	}
	// Sequence 0 was retired below the floor.
	retire, err := p.add(wire.NewConnectionIDFrame{Sequence: 0, ConnectionID: []byte("cid-0000")})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := p.active[0]; ok {
		t.Fatal("retired CID revived", retire)
	}
	retire, err = p.add(wire.NewConnectionIDFrame{Sequence: 1, ConnectionID: []byte("cid-0001"), StatelessResetToken: [16]byte{1}})
	if err != nil || slices.Contains(retire, 1) {
		t.Fatal("kept reservation retired by its own retransmission", retire, err)
	}
	if id, ok := p.active[1]; !ok || id.reservation != candidate {
		t.Fatal("kept reservation lost")
	}
	retire, err = p.add(wire.NewConnectionIDFrame{Sequence: 5, RetirePriorTo: 3, ConnectionID: []byte("cid-0005"), StatelessResetToken: [16]byte{5}})
	if err != nil || !slices.Contains(retire, 1) {
		t.Fatal("retire_prior_to didn't revoke the kept reservation", retire, err)
	}
	if _, ok := p.active[1]; ok || p.isKept(1) || !p.migrationRevoked(&migrationCandidate{peerSequence: 1, hasPeerSequence: true}) {
		t.Fatal("revoked reservation still live")
	}
}

// A real staged local migration, as an AddPath handle's, doesn't hold
// automatic rotation back, and its CID survives the rotation.
func TestRotationWithStagedLocalMigration(t *testing.T) {
	params := streamParameters()
	params.ActiveConnectionIDLimit = 8
	c, _ := sendingPathPair(t, wire.Version1, params)
	c.config.RotatePeerIDs = true
	app := c.multipath.path(0).application
	if app.network == nil {
		app.network = &pathTuple{netip.MustParseAddrPort("192.0.2.1:1000"), netip.MustParseAddrPort("192.0.2.9:443")}
	}
	candidate, err := c.prepareLocalPathProbe(0, netip.MustParseAddrPort("192.0.2.1:2000"), time.Unix(100, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !candidate.hasPeerSequence {
		seq, ok := c.multipath.path(0).peer.reserveMigrationID(candidate)
		if !ok {
			t.Fatal("no CID for the candidate")
		}
		candidate.peerSequence, candidate.hasPeerSequence = seq, true
	}
	peers := c.multipath.path(0).peer
	reserved := peers.active[candidate.peerSequence].cid
	before := peers.current
	c.peerRotationAt = c.sentTotals.packets
	c.maybeRotatePeerID()
	if peers.current == before {
		t.Fatal("a staged local migration held rotation back")
	}
	if id, ok := peers.migrationID(candidate, candidate.peerSequence); !ok || string(id.cid) != string(reserved) {
		t.Fatal("rotation took the staged migration's CID")
	}
}
