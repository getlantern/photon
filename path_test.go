package quic

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

func TestPublicMultipath(t *testing.T) {
	for _, version := range []Version{Version1, Version2} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			clientTLS, serverTLS := dialTLS(t)
			listener, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{EnableMultipath: true})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
			client, err := DialAddr(ctx, listener.Addr().String(), clientTLS, &Config{Versions: []Version{version}, EnableMultipath: true, LocalAddr: bind})
			if err != nil {
				t.Fatal(err)
			}
			defer client.server.Close()
			server, err := listener.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !client.ConnectionState().SupportsMultipath || !server.ConnectionState().SupportsMultipath {
				t.Fatal("multipath not negotiated")
			}
			remote := listener.Addr().(*net.UDPAddr)
			if _, err := server.OpenPath(ctx, 1, bind, client.LocalAddr().(*net.UDPAddr)); err == nil {
				t.Fatal("server initiated path")
			}
			canceled, stop := context.WithCancel(ctx)
			stop()
			if _, err := client.OpenPath(canceled, 1, bind, remote); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			path, err := client.OpenPath(ctx, 1, bind, remote)
			if err != nil {
				t.Fatal(err)
			}
			if err := client.SetPathBackup(ctx, 1, true); err != nil {
				t.Fatal(err)
			}
			if err := client.SetPathBackup(ctx, 1, false); err != nil {
				t.Fatal(err)
			}
			if err := server.SetPathBackup(ctx, 1, true); err != nil {
				t.Fatal(err)
			}
			if err := client.SetPathBackup(ctx, 4, true); err == nil {
				t.Fatal("accepted unknown status path")
			}
			if path.ID() != 1 || path.LocalAddr().String() == client.LocalAddr().String() {
				t.Fatal("invalid path handle")
			}
			if _, err := client.OpenPath(ctx, 1, bind, remote); err == nil {
				t.Fatal("reused path")
			}
			if err := path.Close(); err != nil {
				t.Fatal(err)
			}
			if err := path.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := client.OpenPath(ctx, 1, bind, remote); err == nil {
				t.Fatal("reused abandoned path")
			}

			second, err := client.OpenPath(ctx, 2, bind, remote)
			if err != nil {
				t.Fatal(err)
			}
			defer second.Close()
			blackhole, err := net.ListenUDP("udp4", bind)
			if err != nil {
				t.Fatal(err)
			}
			defer blackhole.Close()
			attempt, stop := context.WithCancel(ctx)
			defer stop()
			result := make(chan error, 1)
			go func() {
				_, err := client.OpenPath(attempt, 3, bind, blackhole.LocalAddr().(*net.UDPAddr))
				result <- err
			}()
			// A queued challenge proves initiation happened before cancellation.
			if err := blackhole.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			packet := make([]byte, 1500)
			_, source, err := blackhole.ReadFromUDP(packet)
			if err != nil {
				t.Fatal(err)
			}
			stop()
			select {
			case err := <-result:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("validation cancellation: %v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if _, err := client.OpenPath(ctx, 3, bind, remote); err == nil {
				t.Fatal("reused canceled probe ID")
			}
			released, err := net.ListenUDP("udp4", source)
			if err != nil {
				t.Fatalf("canceled path retained socket: %v", err)
			}
			released.Close()

			// Retire the primary path using only the public path-control API.
			if err := client.AbandonPath(ctx, 0); err != nil {
				t.Fatal(err)
			}
			if err := client.AbandonPath(ctx, 0); err != nil {
				t.Fatal(err)
			}
			if err := client.AbandonPath(ctx, 2); err == nil {
				t.Fatal("abandoned last viable path")
			}
			if err := second.Close(); err == nil {
				t.Fatal("closed last viable path handle")
			}
			send, err := client.OpenUniStreamSync(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := send.Write([]byte("public multipath")); err != nil {
				t.Fatal(err)
			}
			if err := send.Close(); err != nil {
				t.Fatal(err)
			}
			receive, err := server.AcceptUniStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := receive.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(receive)
			if err != nil || string(data) != "public multipath" {
				t.Fatalf("data=%q err=%v", data, err)
			}
		})
	}
}

// As each closed or skipped path is released, both endpoints raise their
// maximum path ID with MAX_PATH_ID and issue CIDs for the next one, so a
// client can open and close paths well past the initial maximum.
func TestPublicMultipathPathIDsRotate(t *testing.T) {
	clientTLS, serverTLS := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{EnableMultipath: true})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, err := DialAddr(ctx, listener.Addr().String(), clientTLS, &Config{EnableMultipath: true, LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer client.server.Close()
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	remote := listener.Addr().(*net.UDPAddr)
	// Odd IDs only: each initiation abandons the ID it skips, or the four
	// skipped would hold every slot and the last open would never finish.
	for id := uint64(1); id <= 9; id += 2 {
		path, err := client.OpenPath(ctx, id, bind, remote)
		if err != nil {
			t.Fatalf("path %d: %v", id, err)
		}
		if err := path.Close(); err != nil {
			t.Fatalf("close path %d: %v", id, err)
		}
	}
	send, err := client.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := send.Write([]byte("after five paths")); err != nil {
		t.Fatal(err)
	}
	if err := send.Close(); err != nil {
		t.Fatal(err)
	}
	receive, err := server.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(receive)
	if err != nil || string(data) != "after five paths" {
		t.Fatalf("data=%q err=%v", data, err)
	}
}

func TestPublicMultipathFallback(t *testing.T) {
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	c, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{EnableMultipath: true, LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer c.server.Close()
	if c.ConnectionState().SupportsMultipath {
		t.Fatal("unilateral negotiation")
	}
	if _, err := c.OpenPath(ctx, 1, bind, l.Addr().(*net.UDPAddr)); err == nil {
		t.Fatal("opened unnegotiated path")
	}
}

// TestPublicWildcardMultipath dials and listens on wildcard sockets, which
// packet info lets use multipath: both ends report the concrete loopback
// address, and a second path opens from another socket.
func TestPublicWildcardMultipath(t *testing.T) {
	if !transport.SupportsPacketInfo {
		clientTLS, serverTLS := dialTLS(t)
		if _, err := ListenAddr("0.0.0.0:0", serverTLS, &Config{EnableMultipath: true}); err == nil {
			t.Fatal("accepted wildcard listener without packet info")
		}
		if _, err := DialAddr(context.Background(), "127.0.0.1:1", clientTLS, &Config{EnableMultipath: true}); err == nil {
			t.Fatal("accepted wildcard client without packet info")
		}
		return
	}
	for _, version := range []Version{Version1, Version2} {
		t.Run(fmt.Sprintf("%x", version), func(t *testing.T) {
			clientTLS, serverTLS := dialTLS(t)
			l, err := ListenAddr("0.0.0.0:0", serverTLS, &Config{EnableMultipath: true})
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: l.Addr().(*net.UDPAddr).Port}
			c, err := DialAddr(ctx, target.String(), clientTLS, &Config{Versions: []Version{version}, EnableMultipath: true})
			if err != nil {
				t.Fatal(err)
			}
			defer c.CloseWithError(0, "")
			server, err := l.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !c.ConnectionState().SupportsMultipath || !server.ConnectionState().SupportsMultipath {
				t.Fatal("multipath not negotiated")
			}
			if got := server.LocalAddr().String(); got != target.String() {
				t.Fatalf("server local %s, want %s", got, target)
			}
			if got := c.LocalAddr().(*net.UDPAddr); !got.IP.Equal(net.IPv4(127, 0, 0, 1)) {
				t.Fatalf("client local %s, want 127.0.0.1", got)
			}
			if _, err := c.OpenPath(ctx, 1, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, target); err != nil {
				t.Fatal(err)
			}
			if local, _, ok := server.PathAddresses(1); !ok || local.String() != target.String() {
				t.Fatalf("server path 1 local %v %t, want %s", local, ok, target)
			}
		})
	}
}

func TestServerAbandonKeepsListenerSocket(t *testing.T) {
	clientTLS, serverTLS := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{EnableMultipath: true})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, err := DialAddr(ctx, listener.Addr().String(), clientTLS, &Config{EnableMultipath: true, LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer client.server.Close()
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	path, err := client.OpenPath(ctx, 1, bind, listener.Addr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer path.Close()
	// The server's paths share the listener socket. Abandonment must not close it.
	if err := server.AbandonPath(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if err := server.AbandonPath(ctx, 0); err == nil {
		t.Fatal("accepted final server path abandonment")
	}
	another, err := DialAddr(ctx, listener.Addr().String(), clientTLS, nil)
	if err != nil {
		t.Fatalf("listener stopped accepting: %v", err)
	}
	defer another.server.Close()
	peer, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]*Conn{{client, server}, {another, peer}} {
		send, err := pair[0].OpenUniStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := send.Write([]byte("listener alive")); err != nil {
			t.Fatal(err)
		}
		if err := send.Close(); err != nil {
			t.Fatal(err)
		}
		receive, err := pair[1].AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		receive.SetReadDeadline(time.Now().Add(time.Second))
		b, err := io.ReadAll(receive)
		if err != nil || string(b) != "listener alive" {
			t.Fatal(string(b), err)
		}
	}
}

func TestConcurrentPathClosePreservesSurvivor(t *testing.T) {
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{EnableMultipath: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	c, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{EnableMultipath: true, LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer c.server.Close()
	peer, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	paths := make([]*Path, 2)
	for i := range paths {
		paths[i], err = c.OpenPath(ctx, uint64(i+1), bind, l.Addr().(*net.UDPAddr))
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := c.AbandonPath(ctx, 0); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 2)
	start := make(chan struct{})
	for _, p := range paths {
		go func() { <-start; result <- p.Close() }()
	}
	close(start)
	successes := 0
	for range paths {
		select {
		case err := <-result:
			if err == nil {
				successes++
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if successes != 1 {
		t.Fatalf("successful closes=%d; want one", successes)
	}
	send, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := send.Write([]byte("survived")); err != nil {
		t.Fatal(err)
	}
	if err := send.Close(); err != nil {
		t.Fatal(err)
	}
	receive, err := peer.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := receive.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(receive)
	if err != nil || string(data) != "survived" {
		t.Fatalf("data=%q err=%v", data, err)
	}
}

// A path can use the other address family when the server has an address in
// it: the handshake runs over one family, path 1 opens in the other to the
// server's preferred address there, and the first path is abandoned.
func TestCrossFamilyPath(t *testing.T) {
	for _, version := range []Version{Version1, Version2} {
		for _, family := range [][2]string{{"127.0.0.1", "::1"}, {"::1", "127.0.0.1"}} {
			t.Run(fmt.Sprintf("%v/%s-to-%s", version, family[0], family[1]), func(t *testing.T) {
				first, second := netip.MustParseAddr(family[0]), netip.MustParseAddr(family[1])
				clientTLS, serverTLS := dialTLS(t)
				clientTLS.ServerName = "127.0.0.1" // The fixture certificate authenticates this identity over either family.
				l, err := ListenAddr(netip.AddrPortFrom(first, 0).String(), serverTLS, &Config{Versions: []Version{version}, EnableMultipath: true, PreferredAddresses: []netip.AddrPort{netip.AddrPortFrom(second, 0)}})
				if err != nil {
					t.Fatal(err)
				}
				defer l.Close()
				other := l.PreferredAddresses()[0]
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				client, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{Versions: []Version{version}, EnableMultipath: true, LocalAddr: net.UDPAddrFromAddrPort(netip.AddrPortFrom(first, 0))})
				if err != nil {
					t.Fatal(err)
				}
				defer client.server.Close()
				server, err := l.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				path, err := client.OpenPath(ctx, 1, net.UDPAddrFromAddrPort(netip.AddrPortFrom(second, 0)), net.UDPAddrFromAddrPort(other))
				if err != nil {
					t.Fatal(err)
				}
				if err := client.AbandonPath(ctx, 0); err != nil {
					t.Fatal(err)
				}
				for _, pair := range [][2]*Conn{{client, server}, {server, client}} {
					send, err := pair[0].OpenUniStreamSync(ctx)
					if err != nil {
						t.Fatal(err)
					}
					want := make([]byte, 200_000)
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
						t.Fatal("transfer over the other family", len(got), err)
					}
				}
				local, remote, ok := server.PathAddresses(1)
				if !ok || local.String() != other.String() || remote.String() != path.LocalAddr().String() {
					t.Fatal("server path 1 addresses", local, remote, path.LocalAddr())
				}
			})
		}
	}
}
