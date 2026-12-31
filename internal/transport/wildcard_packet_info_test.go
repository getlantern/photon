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

// wildcardRuntimes starts a server on serverSockets and a client on
// clientSocket dialing serverAddress, both with migration enabled, and
// returns them once the server has accepted.
func wildcardRuntimes(t *testing.T, ctx context.Context, v wire.Version, serverSockets []*net.UDPConn, clientSocket *net.UDPConn, serverAddress netip.AddrPort) (client, server *Conn, cr, sr *UDPServer) {
	t.Helper()
	client, template := testPair(t, v, streamParameters())
	client.config.EnableMigration = true
	template.config.EnableMigration = true
	template.config.Parameters.DisableActiveMigration = false
	codec, _ := token.NewRetryTokens([32]byte{17}, nil, time.Minute)
	endpoint, err := NewServerEndpoint(template.config, codec, 4)
	if err != nil {
		t.Fatal(err)
	}
	sr, err = NewUDPServerWithSockets(serverSockets, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sr.Close() })
	ce, err := NewClientEndpoint(client, serverAddress)
	if err != nil {
		t.Fatal(err)
	}
	cr, err = NewUDPServer(clientSocket, ce)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cr.Close() })
	server, _, err = sr.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range []struct {
		runtime *UDPServer
		conn    *Conn
	}{{cr, client}, {sr, server}} {
		if err := pair.runtime.Wait(ctx, func(*ServerEndpoint) (bool, error) { return pair.conn.multipath != nil, nil }); err != nil {
			t.Fatal(err)
		}
	}
	return client, server, cr, sr
}

// TestWildcardIPv6OnlySocketFailureSparesIPv4 runs a server on 0.0.0.0:P and
// an IPv6-only [::]:P. The IPv6 socket carries no IPv4 paths, so its failure
// must leave an IPv4 connection on the other socket alone.
func TestWildcardIPv6OnlySocketFailureSparesIPv4(t *testing.T) {
	if !udpSupportsPacketInfo {
		t.Skip("packet info unsupported")
	}
	s4 := listenWildcard(t, "udp4")
	port := s4.LocalAddr().(*net.UDPAddr).Port
	s6, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6unspecified, Port: port})
	if err != nil {
		t.Skipf("IPv6-only socket beside IPv4 on one port: %v", err)
	}
	t.Cleanup(func() { s6.Close() })
	cs, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cs.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	serverAddress := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(port))
	_, server, _, sr := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{s4, s6}, cs, serverAddress)
	v6 := netip.AddrPortFrom(netip.IPv6Unspecified(), uint16(port))
	if err := sr.Do(ctx, func(e *ServerEndpoint) error {
		if !e.v6Only[v6] {
			return fmt.Errorf("[::]:%d not marked IPv6-only", port)
		}
		if got := registeredSocket(e.locals, e.v6Only, serverAddress); got != netip.AddrPortFrom(netip.IPv4Unspecified(), uint16(port)) {
			return fmt.Errorf("%v carried by %v", serverAddress, got)
		}
		e.failLocalSocket(v6, errSocketRemoved)
		if _, ok := e.router.entries[server]; !ok || server.Err() != nil {
			return fmt.Errorf("IPv4 connection failed with the IPv6 socket: routed=%t err=%v", ok, server.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestWildcardMigrationClosesUnusedSocket migrates a client dialed through a
// wildcard socket to a concrete one. The wildcard socket carried the old
// path's address and nothing else, so it closes.
//
// Only a dedicated dial endpoint (CloseWhenIdle, as DialAddr sets) retires
// it: on any other, the wildcard stays e.local, where a client AddClient adds
// later sends before its first reply, so it must stay open.
func TestWildcardMigrationClosesUnusedSocket(t *testing.T) {
	if !udpSupportsPacketInfo {
		t.Skip("packet info unsupported")
	}
	for _, dedicated := range []bool{true, false} {
		t.Run(fmt.Sprintf("dedicated=%t", dedicated), func(t *testing.T) {
			ss, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { ss.Close() })
			cs := listenWildcard(t, "udp4")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			client, _, cr, _ := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{ss}, cs, ss.LocalAddr().(*net.UDPAddr).AddrPort())
			if dedicated {
				if err := cr.Do(ctx, func(e *ServerEndpoint) error { e.CloseWhenIdle(); return nil }); err != nil {
					t.Fatal(err)
				}
			}
			if err := cr.Migrate(ctx, client, netip.MustParseAddrPort("127.0.0.1:0")); err != nil {
				t.Fatal(err)
			}
			wildcard := canonicalPeer(cs.LocalAddr().(*net.UDPAddr).AddrPort())
			// It closes once no packet can be on its way there.
			if err := cr.Wait(ctx, func(e *ServerEndpoint) (bool, error) {
				late := time.Now().Before(client.multipath.path(0).application.left[0].until)
				return !late && e.locals[wildcard] != dedicated, nil
			}); err != nil {
				t.Fatalf("wildcard socket %v, dedicated=%t: %v", wildcard, dedicated, err)
			}
			_, err = cs.WriteToUDPAddrPort([]byte{0}, ss.LocalAddr().(*net.UDPAddr).AddrPort())
			if open := err == nil; open == dedicated {
				t.Fatalf("wildcard socket open=%t (write error %v)", open, err)
			}
		})
	}
}

// TestOutboundRouteSkipsRetiredSocket removes a concrete socket that shares
// its port with a wildcard. The closed socket stays in s.sockets, but output
// for its address must leave through the wildcard, naming the source.
func TestOutboundRouteSkipsRetiredSocket(t *testing.T) {
	if !udpSupportsPacketInfo {
		t.Skip("packet info unsupported")
	}
	wildcard := listenWildcard(t, "udp4")
	port := wildcard.LocalAddr().(*net.UDPAddr).AddrPort().Port()
	retired, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	retired.Close()
	local := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port)
	wildcardKey := netip.AddrPortFrom(netip.IPv4Unspecified(), port)
	s := &UDPServer{
		sockets:  map[netip.AddrPort]net.PacketConn{wildcardKey: wildcard, local: retired},
		endpoint: &ServerEndpoint{locals: map[netip.AddrPort]bool{wildcardKey: true}, packetInfo: true},
	}
	connection, src := s.outboundRoute(&Outbound{Local: local})
	if connection != net.PacketConn(wildcard) || src.addr != local.Addr() {
		t.Fatalf("routed to %v from %v, want the wildcard from %v", connection, src.addr, local.Addr())
	}
	s.endpoint.locals[local] = true
	if connection, src := s.outboundRoute(&Outbound{Local: local}); connection != net.PacketConn(retired) || src.addr.IsValid() {
		t.Fatalf("a registered concrete socket must take its own address")
	}
}

// TestWildcardPendingDialSurvivesOtherSocket removes another socket while a
// client dialed through a wildcard socket still waits for its first reply,
// and so has no network owner. Its own socket is fine, so it must survive.
func TestWildcardPendingDialSurvivesOtherSocket(t *testing.T) {
	if !udpSupportsPacketInfo {
		t.Skip("packet info unsupported")
	}
	silent, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { silent.Close() })
	client, _ := testPair(t, wire.Version1, streamParameters())
	client.config.EnableMigration = true
	ce, err := NewClientEndpoint(client, silent.LocalAddr().(*net.UDPAddr).AddrPort())
	if err != nil {
		t.Fatal(err)
	}
	cr, err := NewUDPServer(listenWildcard(t, "udp4"), ce)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cr.Close() })
	other, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cr.addSocket(ctx, other); err != nil {
		t.Fatal(err)
	}
	if err := cr.Do(ctx, func(e *ServerEndpoint) error {
		if e.networks[client] != nil {
			return fmt.Errorf("owner bound before any reply")
		}
		if err := cr.removeSocketOnOwner(e, canonicalPeer(other.LocalAddr().(*net.UDPAddr).AddrPort())); err != nil {
			return err
		}
		if _, ok := e.router.entries[client]; !ok || client.Err() != nil {
			return fmt.Errorf("pending dial failed with another socket: routed=%t err=%v", ok, client.Err())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestSocketCoversPrecedence checks which registered socket carries a path,
// as outbound routing picks it: a concrete socket beats a wildcard on its
// port, and 0.0.0.0 beats a dual-stack [::] for IPv4. A failing wildcard
// must leave the others' paths alone.
func TestSocketCoversPrecedence(t *testing.T) {
	v4 := netip.MustParseAddrPort("0.0.0.0:443")
	v6 := netip.MustParseAddrPort("[::]:443")
	concrete := netip.MustParseAddrPort("127.0.0.1:443")
	other := netip.MustParseAddrPort("127.0.0.2:443")
	global6 := netip.MustParseAddrPort("[2001:db8::1]:443")
	cases := []struct {
		name          string
		locals        []netip.AddrPort
		v6Only        bool
		socket, local netip.AddrPort
		want          bool
	}{
		{"concrete beats 0.0.0.0", []netip.AddrPort{v4, concrete}, false, v4, concrete, false},
		{"0.0.0.0 carries the rest", []netip.AddrPort{v4, concrete}, false, v4, other, true},
		{"concrete owns itself", []netip.AddrPort{v4, concrete}, false, concrete, concrete, true},
		{"0.0.0.0 beats dual-stack [::]", []netip.AddrPort{v4, v6}, false, v6, concrete, false},
		{"dual-stack [::] alone carries IPv4", []netip.AddrPort{v6}, false, v6, concrete, true},
		{"IPv6-only [::] carries no IPv4", []netip.AddrPort{v6}, true, v6, concrete, false},
		{"[::] carries IPv6", []netip.AddrPort{v4, v6}, true, v6, global6, true},
		{"0.0.0.0 carries no IPv6", []netip.AddrPort{v4, v6}, false, v4, global6, false},
		{"other port", []netip.AddrPort{v4}, false, v4, netip.MustParseAddrPort("127.0.0.1:444"), false},
	}
	for _, tc := range cases {
		e := &ServerEndpoint{locals: map[netip.AddrPort]bool{}}
		for _, l := range tc.locals {
			e.locals[l] = true
		}
		if tc.v6Only {
			e.v6Only = map[netip.AddrPort]bool{v6: true}
		}
		if got := e.socketCovers(tc.socket, tc.local); got != tc.want {
			t.Errorf("%s: socketCovers(%v, %v) = %t", tc.name, tc.socket, tc.local, got)
		}
		// The answer must agree with registeredSocket's, and still hold once
		// failLocalSocket has deregistered the failing socket.
		if got := registeredSocket(e.locals, e.v6Only, tc.local) == tc.socket; got != tc.want && tc.socket != tc.local {
			t.Errorf("%s: registeredSocket disagrees", tc.name)
		}
		delete(e.locals, tc.socket)
		if got := e.socketCovers(tc.socket, tc.local); got != tc.want {
			t.Errorf("%s: after deregistering, socketCovers = %t", tc.name, got)
		}
	}
}

// TestWildcardWithoutOwnerRepliesFromWildcard runs a wildcard server with
// neither migration nor multipath, so it installs no address-aware registry.
// It must not learn locals then: a version negotiation reply naming a
// concrete local would find no socket and be dropped.
func TestWildcardWithoutOwnerRepliesFromWildcard(t *testing.T) {
	_, template := testPair(t, wire.Version1, streamParameters())
	template.config.EnableMigration = false
	codec, _ := token.NewRetryTokens([32]byte{17}, nil, time.Minute)
	endpoint, err := NewServerEndpoint(template.config, codec, 4)
	if err != nil {
		t.Fatal(err)
	}
	ss := listenWildcard(t, "udp4")
	sr, err := NewUDPServer(ss, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sr.Close() })
	if sr.packetInfo {
		t.Fatal("learning locals without an address-aware registry")
	}
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { probe.Close() })
	// A long header with an unknown version, padded to 1200 bytes.
	initial := make([]byte, 1200)
	initial[0] = 0xc0
	copy(initial[1:5], []byte{0x0a, 0x1a, 0x2a, 0x3a})
	initial[5] = 8
	copy(initial[6:14], "destcid0")
	initial[14] = 8
	copy(initial[15:23], "srccid00")
	server := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), ss.LocalAddr().(*net.UDPAddr).AddrPort().Port())
	if _, err := probe.WriteToUDPAddrPort(initial, server); err != nil {
		t.Fatal(err)
	}
	probe.SetReadDeadline(time.Now().Add(2 * time.Second))
	buffer := make([]byte, 1500)
	n, _, err := probe.ReadFromUDPAddrPort(buffer)
	if err != nil {
		t.Fatalf("no version negotiation reply: %v", err)
	}
	if n < 7 || buffer[0]&0x80 == 0 || [4]byte(buffer[1:5]) != [4]byte{} {
		t.Fatalf("reply is not version negotiation: % x", buffer[:min(n, 16)])
	}
}
