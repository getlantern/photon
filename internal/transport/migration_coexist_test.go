package transport

import (
	"errors"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// TestAutomaticMigrationBesideStaged: a Migrate can run while staged AddPath
// candidates probe. It holds the path's ordinary output wherever it sits among
// them; a Switch waits for it, since it would move the path again; and its
// commit leaves the staged candidates, on the same peer address, switchable.
func TestAutomaticMigrationBesideStaged(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		for _, base := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/base=%v", v, base), func(t *testing.T) {
				params := streamParameters()
				params.ActiveConnectionIDLimit = maxLocalMigrations + 2
				c, peer := testPair(t, v, params)
				drivePair(t, c, peer, false, false)
				old := netip.MustParseAddrPort("192.0.2.1:443")
				remote := netip.MustParseAddrPort("192.0.2.2:444")
				if err := c.activateBasePath(old, remote); err != nil {
					t.Fatal(err)
				}
				if err := peer.activateBasePath(remote, old); err != nil {
					t.Fatal(err)
				}
				c.multipath.baseOnly, peer.multipath.baseOnly = base, base
				c.peerParams.DisableActiveMigration = false
				for seq := uint64(len(c.multipath.path(0).peer.active)); len(c.multipath.path(0).peer.active) <= maxLocalMigrations; seq++ {
					if _, err := c.multipath.receiveNew(pathNew(0, seq, 0, fmt.Sprintf("peer%04d", seq))); err != nil {
						t.Fatal("supply peer CID", seq, err)
					}
				}
				now := time.Unix(101, 0)
				local := func(i int) netip.AddrPort { return netip.AddrPortFrom(old.Addr(), uint16(500+i)) }
				app := c.multipath.path(0).application
				staged, err := c.prepareLocalPathProbe(0, local(0), now)
				if err != nil {
					t.Fatal(err)
				}
				if app.heldMigration() != nil {
					t.Fatal("a staged probe held ordinary output")
				}
				automatic, err := c.prepareLocalMigration(0, local(1), now)
				if err != nil {
					t.Fatal("Migrate beside a staged candidate", err)
				}
				later, err := c.prepareLocalPathProbe(0, local(2), now)
				if err != nil {
					t.Fatal("staged probe beside a Migrate", err)
				}
				if app.heldMigration() != automatic || app.pendingMigrate() != automatic {
					t.Fatal("the Migrate among staged candidates doesn't hold output")
				}
				// Every candidate gets a probe, with its own peer CID.
				for range 2 * maxLocalMigrations {
					raw, _, err := c.nextLocalMigrationProbe(0, now)
					if err != nil {
						t.Fatal(err)
					}
					if raw == nil {
						break
					}
				}
				for _, candidate := range []*migrationCandidate{staged, automatic, later} {
					if !candidate.hasPeerSequence {
						t.Fatal("candidate without a peer CID", candidate.tuple.local)
					}
					candidate.validation.state = PathValidated
				}
				if err := c.commitLocalMigration(0, staged, time.Unix(101, 0)); !errors.Is(err, errSwitchDuringMigrate) {
					t.Fatal("Switch during a Migrate", err)
				}
				if app.network.local != old || !app.ownsLocalMigration(staged) {
					t.Fatal("refused Switch changed the path")
				}
				if err := c.commitLocalMigration(0, automatic, time.Unix(101, 0)); err != nil {
					t.Fatal("Migrate commit beside staged candidates", err)
				}
				if app.network.local != local(1) || app.heldMigration() != nil || !app.ownsLocalMigration(staged) || !app.ownsLocalMigration(later) {
					t.Fatal("Migrate commit disturbed staged candidates", app.network.local, len(app.localMigrations))
				}
				if err := c.commitLocalMigration(0, staged, time.Unix(101, 0)); err != nil || app.network.local != local(0) {
					t.Fatal("Switch after the Migrate", app.network.local, err)
				}
			})
		}
	}
}
