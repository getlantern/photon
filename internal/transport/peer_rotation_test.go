package transport

import (
	"net/netip"
	"testing"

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
