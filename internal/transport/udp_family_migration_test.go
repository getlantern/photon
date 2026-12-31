package transport

import (
	"context"
	"errors"
	"maps"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// TestCrossFamilyMigrationFailureReleasesPreferredAttempt: a cross-family
// migration claims the automatic preferred-address attempt while it runs. One
// that fails, to bind its socket or by cancellation during validation, leaves
// the connection as it found it: same addresses, no new socket, and the
// automatic attempt free to run when a socket in that family appears. A call
// that overlaps another cross-family call is refused before it touches
// either the attempt or the reservation the other holds. If something else has
// come to use the socket meanwhile, that stays until it's done.
func TestCrossFamilyMigrationFailureReleasesPreferredAttempt(t *testing.T) {
	for _, failure := range []string{"bind", "cancel", "used", "overlap"} {
		t.Run(failure, func(t *testing.T) {
			open := func(network string, ip net.IP) *net.UDPConn {
				t.Helper()
				socket, err := net.ListenUDP(network, &net.UDPAddr{IP: ip})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { socket.Close() })
				return socket
			}
			original, local := open("udp4", net.IPv4(127, 0, 0, 1)), open("udp4", net.IPv4(127, 0, 0, 1))
			preferred := open("udp6", net.IPv6loopback) // never answers
			preferredAddr := preferred.LocalAddr().(*net.UDPAddr).AddrPort()
			address := wire.PreferredAddress{ConnectionID: []byte("prefer01"), StatelessResetToken: [16]byte{37}}
			address.IPv6, address.IPv6Port = preferredAddr.Addr().As16(), preferredAddr.Port()
			client, _, _ := preferredAddressPair(t, wire.Version1, address)
			client.config.EnableMigration = true
			client.config.DisablePathMTUDiscovery = true
			endpoint, err := NewClientEndpoint(client, original.LocalAddr().(*net.UDPAddr).AddrPort())
			if err != nil {
				t.Fatal(err)
			}
			runtime, err := NewUDPServer(local, endpoint)
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			var before pathTuple
			var locals map[netip.AddrPort]bool
			snapshot := func() {
				if err := runtime.Do(ctx, func(e *ServerEndpoint) error {
					before, locals = *client.multipath.path(0).application.network, maps.Clone(e.locals)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			snapshot()
			target := netip.MustParseAddrPort("[::1]:0")
			callCtx := ctx
			if failure == "overlap" {
				// Another cross-family call holds the reservation and the claim.
				if err := runtime.Do(ctx, func(*ServerEndpoint) error {
					client.familyMigrating, client.preferredAttempted = true, true
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				// An unbindable target: a call let through fails at bind and
				// would release state it doesn't own.
				err := runtime.MigratePath(ctx, client, 0, netip.MustParseAddrPort("[2001:db8::7]:0"))
				if !errors.Is(err, errPathInitiation) {
					t.Fatal("overlapping cross-family call", err)
				}
				if err := runtime.Do(ctx, func(*ServerEndpoint) error {
					if !client.familyMigrating || !client.preferredAttempted {
						t.Error("overlapping call released another call's reservation or claim")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				return
			}
			if failure == "bind" {
				target = netip.MustParseAddrPort("[2001:db8::7]:0") // not assigned to this host
			} else {
				var stop context.CancelFunc
				callCtx, stop = context.WithTimeout(ctx, 300*time.Millisecond)
				defer stop()
			}
			var opened netip.AddrPort
			if failure == "used" {
				// Once the call waits for an answer, packets for another path
				// may still be on their way to its socket.
				go runtime.Wait(callCtx, func(*ServerEndpoint) (bool, error) {
					app := client.multipath.path(0).application
					if len(app.localMigrations) == 0 {
						return false, nil
					}
					opened = app.localMigrations[0].tuple.local
					app.left = append(app.left, leftTuple{pathTuple{local: opened}, time.Now().Add(time.Hour)})
					return true, nil
				})
			}
			err = runtime.MigratePath(callCtx, client, 0, target)
			if err == nil {
				t.Fatal("migration to an unanswering or unbindable address succeeded")
			}
			if failure != "bind" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("canceled migration", err)
			}
			if err := runtime.Do(ctx, func(e *ServerEndpoint) error {
				app := client.multipath.path(0).application
				if *app.network != before || len(app.localMigrations) != 0 {
					t.Error("failed migration changed the path", *app.network, before, len(app.localMigrations))
				}
				if failure == "used" {
					if !e.locals[opened] {
						t.Error("failed migration closed a socket in use")
					}
					app.left = nil
					runtime.closeOpened(e)
				}
				if !maps.Equal(e.locals, locals) {
					t.Error("failed migration left a socket registered", e.locals, locals)
				}
				if client.preferredAttempted || client.familyMigrating {
					t.Error("failed migration kept the automatic preferred attempt or its reservation", client.preferredAttempted, client.familyMigrating)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A failed Migrate that can't even undo its attempt, for want of room to note
// the connection ID it used, ends its own connection only: another's socket
// stays open for as long as that uses it.
func TestFailedMigrationSparesOtherConnection(t *testing.T) {
	listen := func() *net.UDPConn {
		s, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ss, cs := listen(), listen()
	client, _, cr, sr := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{ss}, cs, ss.LocalAddr().(*net.UDPAddr).AddrPort())
	sr.Close() // never answers
	migrating, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() { result <- cr.Migrate(migrating, client, netip.MustParseAddrPort("127.0.0.1:0")) }()
	var opened netip.AddrPort
	other := &Conn{}
	if err := cr.Wait(ctx, func(e *ServerEndpoint) (bool, error) {
		state := client.multipath.path(0)
		if len(state.application.localMigrations) == 0 || len(state.application.localMigrations[0].validation.probes) == 0 {
			return false, nil
		}
		opened = state.application.localMigrations[0].tuple.local
		state.peer.retired = make(map[uint64]struct{})
		for n := range uint64(maxPeerCIDHistory) {
			state.peer.retired[1<<40+n] = struct{}{}
		}
		e.networks[other] = &networkOwner{primary: pathTuple{local: opened}}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	stop()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := cr.Do(ctx, func(e *ServerEndpoint) error {
		if !e.locals[opened] {
			t.Error("closed another connection's socket")
		}
		if _, ok := e.router.entries[client]; ok {
			t.Error("the connection goes on, trying again for ever")
		}
		if s, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(opened)); err == nil {
			s.Close()
			t.Error("closed, though still registered")
		}
		delete(e.networks, other)
		cr.closeOpened(e)
		if e.locals[opened] {
			t.Error("still open after its last use")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
