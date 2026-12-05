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
// automatic attempt free to run when a socket in that family appears.
func TestCrossFamilyMigrationFailureReleasesPreferredAttempt(t *testing.T) {
	for _, failure := range []string{"bind", "cancel"} {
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
			if failure == "bind" {
				target = netip.MustParseAddrPort("[2001:db8::7]:0") // not assigned to this host
			} else {
				var stop context.CancelFunc
				callCtx, stop = context.WithTimeout(ctx, 300*time.Millisecond)
				defer stop()
			}
			err = runtime.MigratePath(callCtx, client, 0, target)
			if err == nil {
				t.Fatal("migration to an unanswering or unbindable address succeeded")
			}
			if failure == "cancel" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("canceled migration", err)
			}
			if err := runtime.Do(ctx, func(e *ServerEndpoint) error {
				app := client.multipath.path(0).application
				if *app.network != before || len(app.localMigrations) != 0 {
					t.Error("failed migration changed the path", *app.network, before, len(app.localMigrations))
				}
				if !maps.Equal(e.locals, locals) {
					t.Error("failed migration left a socket registered", e.locals, locals)
				}
				if client.preferredAttempted {
					t.Error("failed migration kept the automatic preferred attempt claimed")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
