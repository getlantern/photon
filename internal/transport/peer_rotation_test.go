package transport

import (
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

// While a migration is under way on the primary path, a due rotation waits.
func TestPeerIDRotationWaitsForMigration(t *testing.T) {
	c, _ := sendingPathPair(t, 1)
	c.config.RotatePeerIDs = true
	app := c.multipath.path(0).application
	app.localMigrations = append(app.localMigrations, &migrationCandidate{})
	before := c.peerIDs.current
	// The first rotation, off the handshake's CID, needs one spare.
	if c.peerIDs.current != 0 || c.peerIDs.spare() < 1 {
		t.Fatal("no first rotation to test", c.peerIDs.current, c.peerIDs.spare())
	}
	c.peerRotationAt = c.sentTotals.packets
	c.maybeRotatePeerID()
	if c.peerIDs.current != before {
		t.Fatal("rotated during a migration")
	}
	app.localMigrations = nil
	c.peerRotationAt = c.sentTotals.packets
	c.maybeRotatePeerID()
	if c.peerIDs.current == before {
		t.Fatal("didn't rotate once the migration ended")
	}
}
