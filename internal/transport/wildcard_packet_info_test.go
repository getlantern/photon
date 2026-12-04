package transport

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

// listenWildcard opens a socket bound to network's unspecified address.
func listenWildcard(t *testing.T, network string) *net.UDPConn {
	t.Helper()
	s, err := net.ListenUDP(network, nil)
	if err != nil {
		t.Skipf("%s wildcard socket: %v", network, err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// TestWildcardSocketsUsePathEngine runs a client and a server on wildcard
// sockets. Packet info binds each datagram to the concrete address it
// reached, so both get the path engine, with its MTU discovery, on the
// loopback address rather than 0.0.0.0 or ::.
func TestWildcardSocketsUsePathEngine(t *testing.T) {
	if !udpSupportsPacketInfo || !udpSupportsMTUDiscovery {
		t.Skip("packet info unsupported")
	}
	cases := []struct {
		name, server, client string
		loopback             netip.Addr
	}{
		{"v4", "udp4", "udp4", netip.MustParseAddr("127.0.0.1")},
		{"dual-stack server", "udp", "udp4", netip.MustParseAddr("127.0.0.1")},
		{"v6", "udp6", "udp6", netip.IPv6Loopback()},
	}
	for _, tc := range cases {
		for _, v := range []wire.Version{wire.Version1, wire.Version2} {
			t.Run(fmt.Sprintf("%s/%x", tc.name, v), func(t *testing.T) {
				client, template := testPair(t, v, streamParameters())
				client.config.EnableMigration = true
				template.config.EnableMigration = true
				ss, cs := listenWildcard(t, tc.server), listenWildcard(t, tc.client)
				codec, _ := token.NewRetryTokens([32]byte{17}, nil, time.Minute)
				endpoint, err := NewServerEndpoint(template.config, codec, 4)
				if err != nil {
					t.Fatal(err)
				}
				sr, err := NewUDPServer(ss, endpoint)
				if err != nil {
					t.Fatal(err)
				}
				defer sr.Close()
				serverAddress := netip.AddrPortFrom(tc.loopback, ss.LocalAddr().(*net.UDPAddr).AddrPort().Port())
				ce, err := NewClientEndpoint(client, serverAddress)
				if err != nil {
					t.Fatal(err)
				}
				cr, err := NewUDPServer(cs, ce)
				if err != nil {
					t.Fatal(err)
				}
				defer cr.Close()
				if !sr.packetInfo || !cr.packetInfo {
					t.Fatalf("packet info server=%t client=%t", sr.packetInfo, cr.packetInfo)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				server, _, err := sr.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, pair := range []struct {
					runtime *UDPServer
					conn    *Conn
					local   netip.AddrPort
				}{
					{cr, client, netip.AddrPortFrom(tc.loopback, cs.LocalAddr().(*net.UDPAddr).AddrPort().Port())},
					{sr, server, serverAddress},
				} {
					if err := pair.runtime.Wait(ctx, func(*ServerEndpoint) (bool, error) {
						c := pair.conn
						if !c.confirmed || c.multipath == nil {
							return false, nil
						}
						a := c.multipath.paths[0].application
						if a.network.local != pair.local {
							return false, fmt.Errorf("path local %v, want %v", a.network.local, pair.local)
						}
						return a.mtu != nil && a.mtu.confirmed > 1200, nil
					}); err != nil {
						t.Fatal(err)
					}
					if local, _, ok := pair.conn.CurrentPathAddresses(0); !ok || local != pair.local {
						t.Fatalf("published local %v %t, want %v", local, ok, pair.local)
					}
				}
				// The wildcard socket carries the server's concrete path, so
				// its failure ends the connection.
				wildcard := canonicalPeer(ss.LocalAddr().(*net.UDPAddr).AddrPort())
				if err := sr.Do(ctx, func(e *ServerEndpoint) error {
					e.failLocalSocket(wildcard, errSocketRemoved)
					if _, ok := e.router.entries[server]; ok || server.Err() == nil {
						return fmt.Errorf("connection survived its socket: routed=%t err=%v", ok, server.Err())
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// TestWildcardRepliesFromReachedAddress dials a wildcard server on a second
// loopback address. The kernel would reply from 127.0.0.1, which the client's
// path to 127.0.0.2 rejects; the source control message keeps the reply on
// the address the client reached.
func TestWildcardRepliesFromReachedAddress(t *testing.T) {
	if !udpSupportsPacketInfo {
		t.Skip("packet info unsupported")
	}
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 2)})
	if err != nil {
		t.Skipf("no second loopback address: %v", err)
	}
	probe.Close()
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		t.Run(fmt.Sprintf("%x", v), func(t *testing.T) {
			client, template := testPair(t, v, streamParameters())
			client.config.EnableMigration = true
			template.config.EnableMigration = true
			ss := listenWildcard(t, "udp4")
			cs, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { cs.Close() })
			codec, _ := token.NewRetryTokens([32]byte{17}, nil, time.Minute)
			endpoint, err := NewServerEndpoint(template.config, codec, 4)
			if err != nil {
				t.Fatal(err)
			}
			sr, err := NewUDPServer(ss, endpoint)
			if err != nil {
				t.Fatal(err)
			}
			defer sr.Close()
			serverAddress := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.2"), ss.LocalAddr().(*net.UDPAddr).AddrPort().Port())
			ce, err := NewClientEndpoint(client, serverAddress)
			if err != nil {
				t.Fatal(err)
			}
			cr, err := NewUDPServer(cs, ce)
			if err != nil {
				t.Fatal(err)
			}
			defer cr.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			server, _, err := sr.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := cr.Wait(ctx, func(*ServerEndpoint) (bool, error) { return client.confirmed, nil }); err != nil {
				t.Fatal(err)
			}
			if err := sr.Wait(ctx, func(*ServerEndpoint) (bool, error) {
				return server.multipath != nil && server.multipath.paths[0].application.network.local == serverAddress, nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
