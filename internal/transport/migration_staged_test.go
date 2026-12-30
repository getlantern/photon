package transport

import (
	"errors"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

func TestStagedLocalProbePreservesBinding(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		for _, base := range []bool{false, true} {
			for _, action := range []string{"switch", "cancel", "socket", "revoked"} {
				t.Run(fmt.Sprintf("%s/base=%v/%s", v, base, action), func(t *testing.T) {
					c, peer := testPair(t, v, streamParameters())
					drivePair(t, c, peer, false, false)
					old := netip.MustParseAddrPort("192.0.2.1:443")
					next := netip.MustParseAddrPort("192.0.2.1:445")
					remote := netip.MustParseAddrPort("192.0.2.2:444")
					if err := c.activateBasePath(old, remote); err != nil {
						t.Fatal(err)
					}
					if err := peer.activateBasePath(remote, old); err != nil {
						t.Fatal(err)
					}
					c.multipath.baseOnly, peer.multipath.baseOnly = base, base
					c.peerParams.DisableActiveMigration = false
					e, err := NewClientEndpoint(c, remote)
					if err != nil {
						t.Fatal(err)
					}
					e.locals = map[netip.AddrPort]bool{old: true, next: true}
					now := time.Unix(101, 0)
					candidate, err := c.prepareLocalPathProbe(0, next, now)
					if err != nil {
						t.Fatal(err)
					}
					raw, tuple, err := c.nextLocalMigrationProbe(0, now)
					if err != nil || raw == nil || tuple.local != next {
						t.Fatal(tuple, err)
					}
					decoded, err := peer.authenticateMultipathPacket(raw, now)
					if err != nil || decoded == nil {
						t.Fatal(err)
					}
					var challenge *wire.PathChallengeFrame
					for _, f := range decoded.packet.frames {
						switch f := f.(type) {
						case wire.PathChallengeFrame:
							copy := f
							challenge = &copy
						default:
							if !wire.ProbingFrame(f) {
								t.Fatalf("probe nominated migration with frame %x", f.Type())
							}
						}
					}
					if challenge == nil {
						t.Fatal("no challenge")
					}
					app := c.multipath.paths[0].application
					// Ordinary output remains possible before and after reachability proof.
					streamID, err := c.OpenStream(false)
					if err != nil {
						t.Fatal(err)
					}
					checkOldOutput := func(label string) {
						t.Helper()
						if _, err := c.WriteStream(streamID, []byte(label), false); err != nil {
							t.Fatal(err)
						}
						for i := 0; i < 40; i++ {
							now = now.Add(time.Millisecond)
							_, where, pkt, err := c.nextBoundMultipathPacket(now)
							if err != nil {
								t.Fatal(err)
							}
							if pkt == nil {
								continue
							}
							decoded, err := peer.authenticateMultipathPacket(pkt, now)
							if err != nil || decoded == nil {
								t.Fatal(err)
							}
							for _, f := range decoded.packet.frames {
								if _, ok := f.(wire.StreamFrame); ok {
									if where.local != old {
										t.Fatal("application data moved before switch")
									}
									return
								}
							}
						}
						t.Fatal("probe blocked established-path data")
					}
					checkOldOutput("before proof")
					response, _ := (wire.PathResponseFrame{Data: challenge.Data}).Append(nil)
					proof := sealPathPayload(t, peer.writeKeys(applicationSpace), peer.peerCID, 0, peer.spaces[applicationSpace].nextPN+20, response)
					if err := c.handleBoundMultipathPacket(proof, next, remote, now); err != nil {
						t.Fatal(err)
					}
					if candidate.validation.state != PathValidated {
						t.Fatal("proof failed")
					}
					for range 3 {
						if err := e.serviceLocalMigrations(c, time.Unix(101, 0)); err != nil {
							t.Fatal(err)
						}
					}
					if candidate.committed || !app.ownsLocalMigration(candidate) || app.network.local != old {
						t.Fatal("automatic switch")
					}
					checkOldOutput("after proof")
					if action != "switch" {
						switch action {
						case "cancel":
							err = c.cancelLocalMigration(0, candidate)
						case "socket":
							delete(e.locals, next)
							err = e.serviceLocalMigrations(c, time.Unix(101, 0))
						case "revoked":
							c.multipath.paths[0].peer.deleteActive(candidate.peerSequence)
							err = e.serviceLocalMigrations(c, time.Unix(101, 0))
						}
						if err != nil {
							t.Fatal(err)
						}
						if candidate.committed || len(app.localMigrations) != 0 || app.network.local != old {
							t.Fatal("cancellation switched or retained candidate")
						}
						if err := c.commitLocalMigration(0, candidate, time.Unix(101, 0)); err == nil {
							t.Fatal("stale candidate switched")
						}
						return
					}
					if err := c.commitLocalMigration(0, candidate, time.Unix(101, 0)); err != nil {
						t.Fatal(err)
					}
					if !candidate.committed || app.network.local != next || len(app.localMigrations) != 0 {
						t.Fatal("explicit switch failed")
					}
				})
			}
		}
	}

}

// Staged candidates share a path, one per local socket and at most
// maxLocalMigrations, beside at most one automatic migration. Every pending
// candidate gets probe output, and cancelling one keeps the others.
func TestStagedLocalProbeAdmission(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		for _, base := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/base=%v", v, base), func(t *testing.T) {
				params := streamParameters()
				params.ActiveConnectionIDLimit = maxLocalMigrations + 2 // a spare peer CID per candidate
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
				now := time.Unix(101, 0)
				// Each candidate reserves its own peer CID.
				for seq := uint64(len(c.multipath.path(0).peer.active)); len(c.multipath.path(0).peer.active) <= maxLocalMigrations; seq++ {
					if _, err := c.multipath.receiveNew(pathNew(0, seq, 0, fmt.Sprintf("peer%04d", seq))); err != nil {
						t.Fatal("supply peer CID", seq, err)
					}
				}
				local := func(i int) netip.AddrPort { return netip.AddrPortFrom(old.Addr(), uint16(500+i)) }
				var staged []*migrationCandidate
				for i := range maxLocalMigrations {
					candidate, err := c.prepareLocalPathProbe(0, local(i), now)
					if err != nil {
						t.Fatal("staged candidate", i, err)
					}
					staged = append(staged, candidate)
					if i == 0 {
						if _, err := c.prepareLocalPathProbe(0, local(0), now); !errors.Is(err, errPathBinding) {
							t.Fatal("second candidate on one socket", err)
						}
						// One automatic migration can join staged candidates;
						// a second can't.
						automatic, err := c.prepareLocalMigration(0, local(9), now)
						if err != nil {
							t.Fatal("automatic migration beside a staged one", err)
						}
						if _, err := c.prepareLocalMigration(0, local(8), now); !errors.Is(err, errPathInitiation) {
							t.Fatal("second automatic migration", err)
						}
						if err := c.cancelLocalMigration(0, automatic); err != nil {
							t.Fatal(err)
						}
					}
				}
				if _, err := c.prepareLocalPathProbe(0, local(maxLocalMigrations), now); !errors.Is(err, errPathInitiation) {
					t.Fatal("candidate beyond the limit", err)
				}
				probed := map[netip.AddrPort]bool{}
				for range 2 * maxLocalMigrations {
					raw, tuple, err := c.nextLocalMigrationProbe(0, now)
					if err != nil {
						t.Fatal(err)
					}
					if raw == nil {
						break
					}
					probed[tuple.local] = true
				}
				for i := range maxLocalMigrations {
					if !probed[local(i)] {
						t.Fatal("candidate never probed", i, probed)
					}
				}
				if err := c.cancelLocalMigration(0, staged[1]); err != nil {
					t.Fatal(err)
				}
				app := c.multipath.path(0).application
				if len(app.localMigrations) != maxLocalMigrations-1 || app.ownsLocalMigration(staged[1]) || !app.ownsLocalMigration(staged[0]) || !app.ownsLocalMigration(staged[2]) {
					t.Fatal("cancel removed the wrong candidates", len(app.localMigrations))
				}
				for _, candidate := range app.localMigrations {
					if _, owned := c.multipath.path(0).peer.migrationID(candidate, candidate.peerSequence); !owned {
						t.Fatal("cancel released another candidate's CID")
					}
				}
			})
		}
	}
}

// Servicing runs before every output pass while a candidate is pending, and a
// validated staged candidate can wait indefinitely for Switch.
func TestServiceLocalMigrationsAllocationFree(t *testing.T) {
	c, peer := testPair(t, wire.Version1, streamParameters())
	drivePair(t, c, peer, false, false)
	old := netip.MustParseAddrPort("192.0.2.1:443")
	next := netip.MustParseAddrPort("192.0.2.1:445")
	remote := netip.MustParseAddrPort("192.0.2.2:444")
	if err := c.activateBasePath(old, remote); err != nil {
		t.Fatal(err)
	}
	c.peerParams.DisableActiveMigration = false
	e, err := NewClientEndpoint(c, remote)
	if err != nil {
		t.Fatal(err)
	}
	e.locals = map[netip.AddrPort]bool{old: true, next: true}
	candidate, err := c.prepareLocalPathProbe(0, next, time.Unix(101, 0))
	if err != nil {
		t.Fatal(err)
	}
	candidate.validation.state = PathValidated
	if allocs := testing.AllocsPerRun(100, func() {
		if err := e.serviceLocalMigrations(c, time.Unix(101, 0)); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("%v allocations per service pass", allocs)
	}
	if !c.multipath.path(0).application.ownsLocalMigration(candidate) {
		t.Fatal("service dropped the validated staged candidate")
	}
}
