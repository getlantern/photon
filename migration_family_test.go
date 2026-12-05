package quic

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"
)

// TestCrossFamilyMigrate moves a connection's primary path to the other
// address family. The server address changes with it, so the target is the
// server's preferred address in that family (RFC 9000, section 9.6).
func TestCrossFamilyMigrate(t *testing.T) {
	for _, version := range []Version{Version1, Version2} {
		for _, mp := range []bool{false, true} {
			for _, family := range [][2]string{{"127.0.0.1", "::1"}, {"::1", "127.0.0.1"}} {
				t.Run(fmt.Sprintf("%v/multipath=%v/%s-to-%s", version, mp, family[0], family[1]), func(t *testing.T) {
					testCrossFamilyMigrate(t, version, mp, netip.MustParseAddr(family[0]), netip.MustParseAddr(family[1]))
				})
			}
		}
	}
}

func testCrossFamilyMigrate(t *testing.T, version Version, mp bool, first, second netip.Addr) {
	clientTLS, serverTLS := dialTLS(t)
	clientTLS.ServerName = "127.0.0.1" // The fixture certificate authenticates this identity over either family.
	l, err := ListenAddr(netip.AddrPortFrom(first, 0).String(), serverTLS, &Config{Versions: []Version{version}, EnableMultipath: mp, PreferredAddresses: []netip.AddrPort{netip.AddrPortFrom(second, 0)}})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	other := l.PreferredAddresses()[0]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{Versions: []Version{version}, EnableMultipath: mp, LocalAddr: net.UDPAddrFromAddrPort(netip.AddrPortFrom(first, 0))})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Migrate(ctx, net.UDPAddrFromAddrPort(netip.AddrPortFrom(second, 0))); err != nil {
		t.Fatal("cross-family migration", err)
	}
	local := client.LocalAddr().(*net.UDPAddr).AddrPort()
	if local.Addr().Unmap() != second || client.RemoteAddr().String() != other.String() {
		t.Fatal("client addresses after migration", client.LocalAddr(), client.RemoteAddr(), other)
	}
	for _, pair := range [][2]*Conn{{client, server}, {server, client}} {
		send, err := pair[0].OpenUniStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		want := make([]byte, 100_000)
		for i := range want {
			want[i] = byte(i)
		}
		if _, err := send.Write(want); err != nil {
			t.Fatal(err)
		}
		if err := send.Close(); err != nil {
			t.Fatal(err)
		}
		receive, err := pair[1].AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		receive.SetReadDeadline(time.Now().Add(3 * time.Second))
		got, err := io.ReadAll(receive)
		if err != nil || string(got) != string(want) {
			t.Fatal("transfer after cross-family migration", len(got), err)
		}
	}
	if server.RemoteAddr().String() != client.LocalAddr().String() || server.LocalAddr().String() != other.String() {
		t.Fatal("server addresses after migration", server.LocalAddr(), server.RemoteAddr(), client.LocalAddr())
	}
	// Moving back needs a server address in the first family, which this
	// server doesn't advertise: the connection stays where it is.
	if err := client.Migrate(ctx, net.UDPAddrFromAddrPort(netip.AddrPortFrom(first, 0))); err == nil || !strings.Contains(err.Error(), "no preferred address") {
		t.Fatal("migrated to a family without a server address", err)
	}
	if client.LocalAddr().String() != local.String() {
		t.Fatal("failed migration moved the path", client.LocalAddr(), local)
	}
	if !mp {
		return
	}
	// Servers accept a preferred-address migration only on the primary path;
	// another path changes family by opening a path in it.
	path, err := client.OpenPath(ctx, 1, net.UDPAddrFromAddrPort(netip.AddrPortFrom(first, 0)), net.UDPAddrFromAddrPort(l.Addr().(*net.UDPAddr).AddrPort()))
	if err != nil {
		t.Fatal("open path in the first family", err)
	}
	if err := path.Migrate(ctx, net.UDPAddrFromAddrPort(netip.AddrPortFrom(second, 0))); err == nil || !strings.Contains(err.Error(), "only the primary path") {
		t.Fatal("additional path migrated across families", err)
	}
}
