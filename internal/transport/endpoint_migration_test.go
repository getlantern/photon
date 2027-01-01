package transport

import (
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

func TestLocalMigrationSocketFailure(t *testing.T) {
	for _, scenario := range []string{"candidate", "candidate-queue-full", "old-after-validation"} {
		t.Run(scenario, func(t *testing.T) {
			c, _ := sendingPathPair(t, wire.Version1)
			old := netip.MustParseAddrPort("192.0.2.1:443")
			next := netip.MustParseAddrPort("192.0.2.1:444")
			remote := netip.MustParseAddrPort("192.0.2.2:443")
			if err := c.bindPreparedPath(0, old, remote); err != nil {
				t.Fatal(err)
			}
			e, err := NewClientEndpoint(c, remote)
			if err != nil {
				t.Fatal(err)
			}
			e.networks = map[*Conn]*networkOwner{c: {conn: c, primary: pathTuple{old, remote}, activationChecked: true}}
			e.locals = map[netip.AddrPort]bool{old: true, next: true}
			candidate, err := c.prepareLocalMigration(0, next, time.Unix(101, 0))
			if err != nil {
				t.Fatal(err)
			}
			c.multipath.paths[0].peer.sentMigrationID(candidate, candidate.peerSequence)
			app := c.multipath.paths[0].application
			before := c.queuedBytes
			failed := next
			if scenario == "old-after-validation" {
				candidate.validation.state = PathValidated
				failed = old
			}
			if scenario == "candidate-queue-full" {
				c.queuedBytes = maxSendBytes
			}
			e.failLocalSocket(failed, errors.New("reader failed"))
			if c.closed || len(e.conns) != 1 {
				t.Fatal("socket failure destroyed viable connection")
			}
			if scenario == "old-after-validation" {
				if app.network.local != next || len(app.localMigrations) != 0 || c.multipath.abandoned[0] != nil {
					t.Fatal("validated replacement lost on old socket failure")
				}
				return
			}
			if app.network.local != old {
				t.Fatal("dead candidate became established")
			}
			if scenario == "candidate-queue-full" {
				if !app.ownsLocalMigration(candidate) || candidate.validation.state != PathValidationFailed {
					t.Fatal("blocked cancellation lost ownership")
				}
				raw, _, err := c.nextLocalMigrationProbe(0, time.Unix(102, 0))
				if err != nil || raw != nil {
					t.Fatal("dead candidate generated output", err)
				}
				c.queuedBytes = before
				if err := e.serviceLocalMigrations(c, time.Unix(101, 0)); err != nil {
					t.Fatal(err)
				}
			}
			if len(app.localMigrations) != 0 {
				t.Fatal("failed candidate retained")
			}
			if _, ok := c.multipath.paths[0].peer.active[candidate.peerSequence]; ok {
				t.Fatal("spent failed candidate CID not retired")
			}
		})
	}
}

// What becomes of path zero when its Transport closes depends on its move to
// another socket, and on path one.
func TestLostTransportPath(t *testing.T) {
	old := netip.MustParseAddrPort("192.0.2.1:443") // the Transport's
	next := netip.MustParseAddrPort("192.0.2.1:444")
	other := netip.MustParseAddrPort("192.0.2.1:445")
	remote := netip.MustParseAddrPort("192.0.2.2:443")
	for _, tc := range []struct {
		name           string
		move, path     PathValidationState // of the move (PathUnchecked: none) and path one
		staged         bool                // the move waits for Switch
		silent         bool                // path one
		late           bool                // the move has timed out
		moved, retired bool
		sends          bool // which ends the connection
	}{
		{name: "no move", path: PathValidated, retired: true},
		{name: "no move, silent path", path: PathValidated, silent: true, retired: true},
		{name: "Migrate under way", move: PathValidating, path: PathValidated},
		{name: "Migrate timed out", move: PathValidating, late: true, path: PathValidated, retired: true},
		{name: "Migrate proven", move: PathValidated, path: PathValidated, moved: true},
		{name: "Migrate failed", move: PathValidationFailed, path: PathValidated, retired: true},
		{name: "staged", move: PathValidated, staged: true, path: PathValidated, retired: true},
		{name: "staged, silent path", move: PathValidated, staged: true, path: PathValidated, silent: true},
		{name: "path being opened", path: PathValidating},
		{name: "no other path", path: PathValidationFailed, sends: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(101, 0)
			c, _ := sendingPathPair(t, wire.Version1)
			for id, local := range []netip.AddrPort{old, other} {
				if err := c.bindPreparedPath(uint64(id), local, remote); err != nil {
					t.Fatal(err)
				}
			}
			e, err := NewClientEndpoint(c, remote)
			if err != nil {
				t.Fatal(err)
			}
			owner := &networkOwner{conn: c, primary: pathTuple{old, remote}, activationChecked: true, lostWriter: true}
			e.networks = map[*Conn]*networkOwner{c: owner}
			e.locals = map[netip.AddrPort]bool{next: true, other: true}
			one := c.multipath.paths[1].application
			one.validation.state = tc.path
			if tc.silent {
				one.budget.Validate()
				if err := c.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
					t.Fatal(err)
				}
				sendQueued(t, c, 1, now)
				now = silencePath(t, c, 1, silentPTOs, now)
			}
			app := c.multipath.paths[0].application
			if tc.move != PathUnchecked {
				candidate, err := c.prepareLocalMigration(0, next, now)
				if err != nil {
					t.Fatal(err)
				}
				c.multipath.paths[0].peer.sentMigrationID(candidate, candidate.peerSequence)
				candidate.validation.state = tc.move
				candidate.explicitSwitch = tc.staged
				if tc.late {
					candidate.validation.expires = now
				}
			}
			// Even a held path answers this, but not on a closed socket.
			app.budget.Validate()
			if err := c.queuePathResponse(0, wire.PathResponseFrame{Data: [8]byte{1}}); err != nil {
				t.Fatal(err)
			}
			sent := false
			for range 5 {
				_, tuple, data, _, err := e.nextConnectionPacket(c, now, nil)
				if err != nil || c.closed {
					t.Fatal("connection ended", err)
				}
				if tc.retired && c.multipath.abandonment(0) == nil {
					t.Fatal("not retired at once; nothing may wake the owner again")
				}
				sent = sent || len(data) != 0 && tuple.local == old
			}
			if sent != tc.sends {
				t.Fatal("packet for the closed Transport:", sent)
			}
			if moved := app.network.local == next; moved != tc.moved {
				t.Fatal("moved:", moved)
			}
			if retired := c.multipath.abandonment(0) != nil; retired != tc.retired {
				t.Fatal("retired:", retired)
			}
			if done := tc.moved || tc.retired; owner.lostWriter == done {
				t.Fatal("looks again:", owner.lostWriter)
			}
		})
	}
}
