package transport

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

func TestOpenPathRejectsMixedAddressFamilies(t *testing.T) {
	maximum := uint64(3)
	client, template := negotiatedPathPair(t, wire.Version1, &maximum, &maximum)
	codec, _ := token.NewRetryTokens([32]byte{17}, nil, time.Minute)
	endpoint, err := NewServerEndpoint(template.config, codec, 4)
	if err != nil {
		t.Fatal(err)
	}
	openSocket := func() *net.UDPConn {
		t.Helper()
		s, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	ss, cs := openSocket(), openSocket()
	sr, err := NewUDPServer(ss, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sr.Close() })
	remote := ss.LocalAddr().(*net.UDPAddr).AddrPort()
	ce, err := NewClientEndpoint(client, remote)
	if err != nil {
		t.Fatal(err)
	}
	cr, err := NewUDPServer(cs, ce)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cr.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	server, _, err := sr.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := cr.Wait(ctx, func(*ServerEndpoint) (bool, error) { return client.confirmed && client.multipath != nil, nil }); err != nil {
		t.Fatal(err)
	}
	for _, side := range []struct {
		r *UDPServer
		c *Conn
	}{{cr, client}, {sr, server}} {
		if err := side.r.Do(ctx, func(*ServerEndpoint) error { return side.c.advertisePathCIDs(1) }); err != nil {
			t.Fatal(err)
		}
	}
	bind := netip.MustParseAddrPort("127.0.0.1:0")
	// Another owner's connection is refused before anything of it runs here.
	var prepared atomic.Int32
	if err := sr.Do(ctx, func(*ServerEndpoint) error { server.SetPrepare(func() { prepared.Add(1) }); return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := cr.OpenPath(ctx, server, 1, bind, remote); !errors.Is(err, errConnectionOwner) {
		t.Fatal("foreign connection's path", err)
	}
	if err := cr.MigratePath(ctx, server, 0, bind); !errors.Is(err, errConnectionOwner) {
		t.Fatal("foreign connection's migration", err)
	}
	if _, err := cr.AddMigrationPath(ctx, server, sr); !errors.Is(err, errConnectionOwner) {
		t.Fatal("foreign connection's added path", err)
	}
	if n := prepared.Load(); n != 0 {
		t.Fatalf("a refused connection was prepared %d times", n)
	}
	if err := sr.Do(ctx, func(*ServerEndpoint) error { server.SetPrepare(nil); return nil }); err != nil {
		t.Fatal(err)
	}
	mixed := netip.AddrPortFrom(netip.IPv6Loopback(), remote.Port())
	if _, err := cr.OpenPath(ctx, client, 1, bind, mixed); !errors.Is(err, errPathBinding) {
		t.Fatal("mixed-family path", err)
	}
	if err := cr.Do(ctx, func(e *ServerEndpoint) error {
		if _, ok := e.router.entries[client]; !ok || client.err != nil {
			return errors.New("rejected path removed the connection")
		}
		if client.multipath.highestInitiated != 0 || client.multipath.paths[1].application != nil || len(e.locals) != 1 {
			return errors.New("rejected path consumed its ID or kept a socket")
		}
		// The engine also refuses a registered local address of the other family.
		if err := client.initiateMultipathPath(1, canonicalPeer(cs.LocalAddr().(*net.UDPAddr).AddrPort()), mixed); !errors.Is(err, errPathBinding) {
			return errors.New("engine accepted a mixed-family tuple")
		}
		if client.multipath.highestInitiated != 0 || client.multipath.paths[1].application != nil {
			return errors.New("engine rejection consumed the path ID")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	opened, err := cr.OpenPath(ctx, client, 1, bind, remote)
	if err != nil {
		t.Fatal("path ID unusable after rejection", err)
	}
	// Another path's probe holds the socket of a path being closed. The socket
	// closes once the probe ends, which nothing reports.
	if err := cr.Do(ctx, func(e *ServerEndpoint) error {
		app := client.multipath.path(0).application
		probe := &migrationCandidate{tuple: pathTuple{local: opened}}
		app.localMigrations = append(app.localMigrations, probe)
		err := cr.closeOpenedPathOnOwner(e, client, 1, opened)
		app.removeLocalMigration(probe) // before an output pass serves it
		if err == nil && !e.locals[opened] {
			err = errors.New("closed a socket that a probe uses")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// Once forgotten, the path still counts as gone from where it no longer is.
	for done := false; !done; time.Sleep(5 * time.Millisecond) {
		if err := cr.Do(ctx, func(e *ServerEndpoint) error {
			done = !e.locals[opened] && client.multipath.path(1) == nil
			if by := (openedSocket{conn: client, path: 1}); done && (cr.socketLeft(e, opened, by) || !cr.socketLeft(e, remote, by)) {
				return errors.New("wrong sockets taken for left by a forgotten path")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	// OpenPath may yet close its socket until the path validates, which one to a
	// silent address doesn't.
	for _, side := range []struct {
		r *UDPServer
		c *Conn
	}{{cr, client}, {sr, server}} {
		if err := side.r.Do(ctx, func(*ServerEndpoint) error { return side.c.advertisePathCIDs(2) }); err != nil {
			t.Fatal(err)
		}
	}
	attempt, stop := context.WithCancel(ctx)
	defer stop()
	silent := openSocket().LocalAddr().(*net.UDPAddr).AddrPort()
	done := make(chan error, 1)
	go func() {
		_, err := cr.OpenPath(attempt, client, 2, bind, silent)
		done <- err
	}()
	for found := false; !found; time.Sleep(time.Millisecond) {
		if err := cr.Do(ctx, func(*ServerEndpoint) error {
			for _, by := range cr.opened {
				if by.pending != (by.path == 2) {
					return errors.New("wrong socket taken for pending")
				}
				found = found || by.path == 2
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
