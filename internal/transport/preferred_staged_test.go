package transport

import (
	"errors"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// TestPreferredMigrationBesideStaged: the automatic preferred-address
// migration starts while a staged AddPath candidate probes, on the
// preferred_address CID the staged one left free. Its commit moves the staged
// candidate to the preferred address, where proof of the old tuple no longer
// counts, and a fresh probe there makes it switchable again.
func TestPreferredMigrationBesideStaged(t *testing.T) {
	for _, version := range []wire.Version{wire.Version1, wire.Version2} {
		t.Run(fmt.Sprintf("%x", version), func(t *testing.T) {
			local := netip.MustParseAddrPort("192.0.2.1:4000")
			stagedLocal := netip.MustParseAddrPort("192.0.2.1:5000")
			original := netip.MustParseAddrPort("192.0.2.2:443")
			preferred := netip.MustParseAddrPort("192.0.2.3:8443")
			address := wire.PreferredAddress{ConnectionID: []byte("prefer01"), StatelessResetToken: [16]byte{19}, IPv4: preferred.Addr().As4(), IPv4Port: preferred.Port()}
			client, server, _ := preferredAddressPair(t, version, address)
			if err := client.activateBasePath(local, original); err != nil {
				t.Fatal(err)
			}
			supplyPeerIDs(t, client)
			client.peerParams.DisableActiveMigration = false
			app := client.multipath.paths[0].application
			now := time.Unix(101, 0)
			pn := uint64(1000)
			respond := func(token [8]byte, at, from netip.AddrPort) {
				t.Helper()
				pn++
				raw := makePeerPacket(t, server, applicationSpace, pn, wire.PathResponseFrame{Data: token})
				if err := client.handleBoundMultipathPacket(raw, at, from, now); err != nil {
					t.Fatal(err)
				}
			}
			probe := func(candidate *migrationCandidate, want pathTuple) [8]byte {
				t.Helper()
				for range 2 * maxLocalMigrations {
					raw, tuple, err := client.nextLocalMigrationProbe(0, now)
					if err != nil {
						t.Fatal(err)
					}
					if raw == nil {
						break
					}
					if tuple == want {
						return candidate.validation.probes[len(candidate.validation.probes)-1].token
					}
				}
				t.Fatal("no probe on", want)
				return [8]byte{}
			}

			staged, err := client.prepareLocalPathProbe(0, stagedLocal, now)
			if err != nil {
				t.Fatal(err)
			}
			// A failed candidate awaiting CID retirement stays failed.
			failed, err := client.prepareLocalPathProbe(0, netip.MustParseAddrPort("192.0.2.1:5001"), now)
			if err != nil {
				t.Fatal(err)
			}
			oldToken := probe(staged, pathTuple{stagedLocal, original})
			respond(oldToken, stagedLocal, original)
			if staged.validation.state != PathValidated || staged.peerSequence == 1 {
				t.Fatal("staged probe", staged.validation.state, staged.peerSequence)
			}

			endpoint := &ServerEndpoint{locals: map[netip.AddrPort]bool{local: true}}
			if err := endpoint.startPreferredMigration(client, now); err != nil {
				t.Fatal(err)
			}
			pending := app.pendingMigrate()
			if pending == nil || !pending.preferred || !client.preferredAttempted || pending.peerSequence != 1 {
				t.Fatal("preferred attempt beside a staged candidate", pending)
			}
			if _, err := client.prepareLocalMigration(0, netip.MustParseAddrPort("192.0.2.1:6000"), now); err == nil {
				t.Fatal("a Migrate beside a pending preferred migration")
			}
			if err := client.commitLocalMigration(0, staged, now); !errors.Is(err, errSwitchDuringMigrate) {
				t.Fatal("Switch during a preferred migration", err)
			}

			token := probe(pending, pathTuple{local, preferred})
			// The server challenges the staged tuple; the response owed there
			// must not follow the candidate to the preferred address.
			pn++
			challenge := makePeerPacket(t, server, applicationSpace, pn, wire.PathChallengeFrame{Data: [8]byte{7, 7, 7}})
			if err := client.handleBoundMultipathPacket(challenge, stagedLocal, original, now); err != nil {
				t.Fatal(err)
			}
			if staged.responsePending == nil && staged.responseTail.count == 0 {
				t.Fatal("no response owed on the staged tuple")
			}
			respond(token, local, preferred)
			failed.validation.state = PathValidationFailed
			spent := staged.peerSequence
			if !app.ownsLocalMigration(failed) {
				t.Fatal("failed candidate already released")
			}
			if err := client.commitLocalMigration(0, pending, now); err != nil {
				t.Fatal(err)
			}
			if *app.network != (pathTuple{local, preferred}) {
				t.Fatal("preferred commit", *app.network)
			}
			if staged.responsePending != nil || staged.responseTail.count != 0 {
				t.Fatal("response owed on the old tuple followed the candidate")
			}
			if !app.ownsLocalMigration(staged) || staged.tuple != (pathTuple{stagedLocal, preferred}) || staged.validation.state != PathValidating || len(staged.validation.probes) != 0 {
				t.Fatal("staged candidate not moved to the preferred address", staged.tuple, staged.validation.state)
			}
			// The CID that went to the original address is retired, not reused.
			peers := client.multipath.path(0).peer
			if _, active := peers.active[spent]; active || staged.hasPeerSequence {
				t.Fatal("moved candidate kept the CID it sent to the old address", spent)
			}
			if _, retired := peers.retired[spent]; !retired {
				t.Fatal("spent CID not retired", spent)
			}
			// Waiting for a fresh CID isn't revocation, for the probe loop or
			// the handle; losing a held reservation is.
			if peers.migrationRevoked(staged) {
				t.Fatal("moved candidate counted as revoked")
			}
			if failed.validation.state != PathValidationFailed || failed.tuple.remote != original {
				t.Fatal("re-point revived a failed candidate", failed.validation.state, failed.tuple)
			}
			// Proof of the old tuple, from either address, doesn't validate the new one.
			respond(oldToken, stagedLocal, original)
			respond(oldToken, stagedLocal, preferred)
			if staged.validation.state == PathValidated {
				t.Fatal("old proof validated the moved candidate")
			}
			if err := client.commitLocalMigration(0, staged, now); err == nil {
				t.Fatal("Switch before validating the preferred address")
			}

			respond(probe(staged, pathTuple{stagedLocal, preferred}), stagedLocal, preferred)
			if !staged.hasPeerSequence || staged.peerSequence == spent {
				t.Fatal("moved candidate probed without a fresh CID", staged.peerSequence)
			}
			if staged.validation.state != PathValidated {
				t.Fatal("moved candidate not validated", staged.validation.state)
			}
			if err := client.commitLocalMigration(0, staged, now); err != nil || *app.network != (pathTuple{stagedLocal, preferred}) {
				t.Fatal("Switch at the preferred address", *app.network, err)
			}
		})
	}
}

// TestPreferredMigrationWaitsForUnreachableStaged: a staged candidate can't
// move to a preferred address in the other family, so the automatic attempt
// waits until it's gone, and none can join once it's pending.
func TestPreferredMigrationWaitsForUnreachableStaged(t *testing.T) {
	local := netip.MustParseAddrPort("192.0.2.1:4000")
	local6 := netip.MustParseAddrPort("[2001:db8::1]:4000")
	original := netip.MustParseAddrPort("192.0.2.2:443")
	preferred := netip.MustParseAddrPort("[2001:db8::3]:8443")
	address := wire.PreferredAddress{ConnectionID: []byte("prefer01"), StatelessResetToken: [16]byte{19}, IPv6: preferred.Addr().As16(), IPv6Port: preferred.Port()}
	client, _, _ := preferredAddressPair(t, wire.Version1, address)
	if err := client.activateBasePath(local, original); err != nil {
		t.Fatal(err)
	}
	supplyPeerIDs(t, client)
	client.peerParams.DisableActiveMigration = false
	app := client.multipath.paths[0].application
	now := time.Unix(101, 0)
	staged, err := client.prepareLocalPathProbe(0, netip.MustParseAddrPort("192.0.2.1:5000"), now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.preparePreferredMigration(local6, preferred, now); err == nil {
		t.Fatal("preferred admission beside an unreachable staged candidate")
	}
	endpoint := &ServerEndpoint{locals: map[netip.AddrPort]bool{local: true, local6: true}}
	if err := endpoint.startPreferredMigration(client, now); err != nil {
		t.Fatal(err)
	}
	if app.pendingMigrate() != nil || client.preferredAttempted {
		t.Fatal("attempt started beside an unreachable staged candidate")
	}
	if err := client.cancelLocalMigration(0, staged); err != nil {
		t.Fatal(err)
	}
	if err := endpoint.startPreferredMigration(client, now); err != nil {
		t.Fatal(err)
	}
	if pending := app.pendingMigrate(); pending == nil || pending.tuple != (pathTuple{local6, preferred}) {
		t.Fatal("attempt after the staged candidate left", pending)
	}
	// Nor can a staged candidate join that couldn't follow it.
	if _, err := client.prepareLocalPathProbe(0, netip.MustParseAddrPort("192.0.2.1:5002"), now); err == nil {
		t.Fatal("staged candidate admitted beside an unreachable preferred migration")
	}
}

// supplyPeerIDs gives path zero spare peer CIDs beyond the preferred one.
func supplyPeerIDs(t *testing.T, c *Conn) {
	t.Helper()
	c.multipath.path(0).peer.limit = maxLocalMigrations + 2
	for seq := uint64(2); seq <= maxLocalMigrations+1; seq++ {
		if _, err := c.multipath.receiveNew(pathNew(0, seq, 0, fmt.Sprintf("peer%04d", seq))); err != nil {
			t.Fatal("supply peer CID", seq, err)
		}
	}
}

func TestMigrationRevoked(t *testing.T) {
	peers := migrationPeerIDs(t)
	candidate := &migrationCandidate{}
	if peers.migrationRevoked(candidate) {
		t.Fatal("candidate without a reservation counted as revoked")
	}
	var ok bool
	candidate.peerSequence, ok = peers.reserveMigrationID(candidate)
	candidate.hasPeerSequence = ok
	if !ok || peers.migrationRevoked(candidate) {
		t.Fatal("reserved candidate counted as revoked", ok)
	}
	id := peers.active[candidate.peerSequence]
	id.reservation = nil
	peers.setActive(candidate.peerSequence, id)
	if !peers.migrationRevoked(candidate) {
		t.Fatal("lost reservation not counted as revoked")
	}
}
