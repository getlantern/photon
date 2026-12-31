package quic

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"
)

// awaitClosed waits until the socket bound to addr is closed, so that the
// address can be bound again.
func awaitClosed(t *testing.T, addr net.Addr) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		socket, err := net.ListenUDP("udp4", addr.(*net.UDPAddr))
		if err == nil {
			socket.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("socket still open:", err)
		}
	}
}

func isOpen(addr net.Addr) bool {
	socket, err := net.ListenUDP("udp4", addr.(*net.UDPAddr))
	if err == nil {
		socket.Close()
	}
	return err != nil
}

func sendOver(t *testing.T, ctx context.Context, from, to *Conn) {
	t.Helper()
	stream, err := from.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte("still here")); err != nil {
		t.Fatal(err)
	}
	stream.Close()
	received, err := to.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	received.SetReadDeadline(time.Now().Add(10 * time.Second))
	if data, err := io.ReadAll(received); err != nil || string(data) != "still here" {
		t.Fatal("payload", string(data), err)
	}
}

// A Transport outlives its connections, so the sockets opened for one must
// close with it: only so many can be open at once.
func TestOpenedSocketsCloseWithConnection(t *testing.T) {
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	for _, tc := range []struct {
		name string
		open func(context.Context, *Conn, net.Addr) (net.Addr, error)
	}{
		{"Migrate", func(ctx context.Context, c *Conn, _ net.Addr) (net.Addr, error) {
			err := c.Migrate(ctx, bind)
			return c.LocalAddr(), err
		}},
		{"OpenPath", func(ctx context.Context, c *Conn, peer net.Addr) (net.Addr, error) {
			path, err := c.OpenPath(ctx, 1, bind, peer.(*net.UDPAddr))
			if err != nil {
				return nil, err
			}
			return path.LocalAddr(), nil
		}},
		{"AbandonPath", func(ctx context.Context, c *Conn, peer net.Addr) (net.Addr, error) {
			path, err := c.OpenPath(ctx, 1, bind, peer.(*net.UDPAddr))
			if err != nil {
				return nil, err
			}
			return path.LocalAddr(), c.AbandonPath(ctx, 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ct, st := dialTLS(t)
			cfg := &Config{EnableMultipath: tc.name != "Migrate"}
			l, err := ListenAddr("127.0.0.1:0", st, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			tr := migrationTransport(t)
			dial := func() (client, server *Conn) {
				client, err := tr.Dial(ctx, l.Addr(), ct, cfg)
				if err != nil {
					t.Fatal(err)
				}
				if server, err = l.Accept(ctx); err != nil {
					t.Fatal(err)
				}
				return client, server
			}
			other, otherServer := dial()
			defer other.CloseWithError(0, "")
			moved, _ := dial()
			addr, err := tc.open(ctx, moved, l.Addr())
			if err != nil {
				t.Fatal(err)
			}
			otherAddr, err := tc.open(ctx, other, l.Addr())
			if err != nil {
				t.Fatal(err)
			}
			moved.CloseWithError(0, "")
			awaitClosed(t, addr)
			if !isOpen(otherAddr) {
				t.Fatal("closed another connection's socket")
			}
			sendOver(t, ctx, other, otherServer)
		})
	}
}

// The socket a connection moved to stays while another connection, which came
// in on it, needs it.
func TestOpenedSocketStaysForOthers(t *testing.T) {
	ct, st := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tr := migrationTransport(t)
	own, err := tr.Listen(st, nil)
	if err != nil {
		t.Fatal(err)
	}
	moved, err := tr.Dial(ctx, l.Addr(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := moved.Migrate(ctx, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}); err != nil {
		t.Fatal(err)
	}
	addr := moved.LocalAddr()
	visitor, err := DialAddr(ctx, addr.String(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer visitor.CloseWithError(0, "")
	host, err := own.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	moved.CloseWithError(0, "")
	// Another connection coming and going shows that the first is gone.
	for range 3 {
		passing, err := tr.Dial(ctx, l.Addr(), ct, nil)
		if err != nil {
			t.Fatal(err)
		}
		passing.CloseWithError(0, "")
		time.Sleep(200 * time.Millisecond)
	}
	if !isOpen(addr) {
		t.Fatal("closed a socket in use")
	}
	sendOver(t, ctx, visitor, host)
	sendOver(t, ctx, host, visitor)
	host.CloseWithError(0, "")
	awaitClosed(t, addr)
}

// Switching to another Transport closes the socket Migrate opened.
func TestSwitchClosesOpenedSocket(t *testing.T) {
	ct, st := dialTLS(t)
	cfg := &Config{EnableMultipath: true}
	l, err := ListenAddr("127.0.0.1:0", st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	move := func(c *Conn) (opened net.Addr, path *Path) {
		t.Helper()
		if err := c.Migrate(ctx, bind); err != nil {
			t.Fatal(err)
		}
		opened = c.LocalAddr()
		path, err := c.AddPath(migrationTransport(t))
		if err != nil {
			t.Fatal(err)
		}
		if err := path.Probe(ctx); err != nil {
			t.Fatal(err)
		}
		if err := path.Switch(); err != nil {
			t.Fatal(err)
		}
		return opened, path
	}
	t.Run("shared", func(t *testing.T) {
		client, err := migrationTransport(t).Dial(ctx, l.Addr(), ct, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseWithError(0, "")
		server, err := l.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		opened, _ := move(client)
		awaitClosed(t, opened)
		sendOver(t, ctx, client, server)
	})
	t.Run("dialed, from the first", func(t *testing.T) {
		client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: bind})
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseWithError(0, "")
		server, err := l.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		second, err := client.OpenPath(ctx, 1, bind, l.Addr().(*net.UDPAddr))
		if err != nil {
			t.Fatal(err)
		}
		path, err := client.AddPath(migrationTransport(t))
		if err != nil {
			t.Fatal(err)
		}
		if err := path.Probe(ctx); err != nil {
			t.Fatal(err)
		}
		if err := path.Switch(); err != nil {
			t.Fatal(err)
		}
		if err := second.Close(); err != nil {
			t.Fatal("closing the other path:", err)
		}
		sendOver(t, ctx, client, server)
	})
	// A dialed connection's own first socket is gone after Migrate. The last
	// one opened must stay for another path to close, until the next Migrate.
	t.Run("dialed", func(t *testing.T) {
		client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: bind})
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseWithError(0, "")
		server, err := l.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		second, err := client.OpenPath(ctx, 1, bind, l.Addr().(*net.UDPAddr))
		if err != nil {
			t.Fatal(err)
		}
		opened, left := move(client)
		if err := second.Close(); err != nil {
			t.Fatal("closing the other path:", err)
		}
		awaitClosed(t, second.LocalAddr())
		sendOver(t, ctx, client, server)
		if err := client.Migrate(ctx, bind); err != nil {
			t.Fatal(err)
		}
		left.Close()
		awaitClosed(t, opened)
		sendOver(t, ctx, client, server)
	})
}

// The socket a connection has left closes once the last connection using it
// goes, though the first lives on.
func TestSocketLeftClosesAfterVisitor(t *testing.T) {
	ct, st := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tr := migrationTransport(t)
	own, err := tr.Listen(st, nil)
	if err != nil {
		t.Fatal(err)
	}
	moved, err := tr.Dial(ctx, l.Addr(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer moved.CloseWithError(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := moved.Migrate(ctx, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}); err != nil {
		t.Fatal(err)
	}
	addr := moved.LocalAddr()
	visitor, err := DialAddr(ctx, addr.String(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer visitor.CloseWithError(0, "")
	host, err := own.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	path, err := moved.AddPath(migrationTransport(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := path.Probe(ctx); err != nil {
		t.Fatal(err)
	}
	if err := path.Switch(); err != nil {
		t.Fatal(err)
	}
	if !isOpen(addr) {
		t.Fatal("closed a socket in use")
	}
	sendOver(t, ctx, visitor, host)
	host.CloseWithError(0, "")
	awaitClosed(t, addr)
	sendOver(t, ctx, moved, server)
}

// A Switch that comes as soon as Migrate has committed still closes the
// socket Migrate opened. On a dialed connection, where Migrate then closes the
// first socket too, one must stay for another path to close.
func TestSwitchRightAfterMigrate(t *testing.T) {
	ct, st := dialTLS(t)
	cfg := &Config{EnableMultipath: true}
	l, err := ListenAddr("127.0.0.1:0", st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	for _, dialed := range []bool{false, true} {
		t.Run(fmt.Sprintf("dialed=%t", dialed), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			for range 20 {
				var client *Conn
				var err error
				if dialed {
					client, err = DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: bind})
				} else {
					client, err = migrationTransport(t).Dial(ctx, l.Addr(), ct, cfg)
				}
				if err != nil {
					t.Fatal(err)
				}
				second, err := client.OpenPath(ctx, 1, bind, l.Addr().(*net.UDPAddr))
				if err != nil {
					t.Fatal(err)
				}
				path, err := client.AddPath(migrationTransport(t))
				if err != nil {
					t.Fatal(err)
				}
				if err := path.Probe(ctx); err != nil {
					t.Fatal(err)
				}
				first := client.LocalAddr().String()
				migrated := make(chan error, 1)
				go func() { migrated <- client.Migrate(ctx, bind) }()
				for client.LocalAddr().String() == first && ctx.Err() == nil {
				}
				target := client.LocalAddr()
				if err := path.Switch(); err != nil {
					t.Fatal(err)
				}
				if err := <-migrated; err != nil {
					t.Fatal(err)
				}
				if !dialed {
					awaitClosed(t, target)
				}
				if err := second.Close(); err != nil {
					t.Fatal("closing the other path:", err)
				}
				client.CloseWithError(0, "")
			}
		})
	}
}

// Once a dialed connection's first socket has failed, a second path that keeps
// moving leaves at most one socket behind, not one for each move.
func TestMovesWithoutFirstSocket(t *testing.T) {
	ct, st := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", st, &Config{EnableMultipath: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.OpenPath(ctx, 1, bind, l.Addr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	first := client.LocalAddr().(*net.UDPAddr).AddrPort()
	if err := client.server.ClosePathSocket(ctx, first); err != nil {
		t.Fatal(err)
	}
	var left []net.Addr
	for n := range 6 {
		left = append(left, second.LocalAddr())
		if err := second.Migrate(ctx, bind); err != nil {
			t.Fatal("move", n, err)
		}
		sendOver(t, ctx, client, server)
	}
	// Each stays open briefly for packets on their way to it.
	for {
		open := 0
		for _, addr := range left {
			if isOpen(addr) {
				open++
			}
		}
		if open <= 1 {
			return
		}
		if ctx.Err() != nil {
			t.Fatal("sockets left open:", open)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A Migrate that hasn't succeeded may yet close its socket, so it doesn't let
// another path's move close the last one a dialed connection can rely on.
func TestPendingMigrateIsNoSpareSocket(t *testing.T) {
	ct, st := dialTLS(t)
	cfg := &Config{EnableMultipath: true}
	l, err := ListenAddr("127.0.0.1:0", st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	relay := newSilencingRelay(t, l.Addr().String())
	peer := relay.conn.LocalAddr().(*net.UDPAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, err := DialAddr(ctx, peer.String(), ct, &Config{EnableMultipath: true, LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.OpenPath(ctx, 1, bind, peer)
	if err != nil {
		t.Fatal(err)
	}
	path, err := client.AddPath(migrationTransport(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := path.Probe(ctx); err != nil {
		t.Fatal(err)
	}
	if err := path.Switch(); err != nil {
		t.Fatal(err)
	}
	free, err := net.ListenUDP("udp4", bind)
	if err != nil {
		t.Fatal(err)
	}
	target := free.LocalAddr().(*net.UDPAddr)
	free.Close()
	relay.silence(target.AddrPort())
	stalled, stop := context.WithCancel(ctx)
	defer stop()
	pending := make(chan error, 1)
	go func() { pending <- client.Migrate(stalled, target) }()
	// The move's first probe shows that it has its socket.
	for probed := false; !probed; time.Sleep(time.Millisecond) {
		if ctx.Err() != nil {
			t.Fatal("no probe from the new address")
		}
		relay.mu.Lock()
		probed = relay.missed
		relay.mu.Unlock()
	}
	if err := second.Migrate(ctx, bind); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	stop()
	if err := <-pending; !errors.Is(err, context.Canceled) {
		t.Fatal("stalled move:", err)
	}
	awaitClosed(t, target)
	sendOver(t, ctx, client, server)
}

// preferredV6 listens on IPv4 with a preferred address on IPv6, where a client
// moves by itself once it has a socket for it.
func preferredV6(t *testing.T) (l *Listener, clientTLS *tls.Config) {
	t.Helper()
	ct, st := dialTLS(t)
	ct.ServerName = "127.0.0.1"
	l, err := ListenAddr("127.0.0.1:0", st, &Config{EnableMultipath: true, PreferredAddresses: []netip.AddrPort{netip.MustParseAddrPort("[::1]:0")}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l, ct
}

func awaitLocal(t *testing.T, ctx context.Context, c *Conn, want net.Addr) {
	t.Helper()
	for c.LocalAddr().String() != want.String() {
		if ctx.Err() != nil {
			t.Fatal("still at", c.LocalAddr())
		}
		time.Sleep(time.Millisecond)
	}
}

// A connection that moves to the server's preferred address by itself, on
// another path's socket, leaves the one Migrate opened, which closes.
func TestAutomaticMoveClosesOpenedSocket(t *testing.T) {
	l, ct := preferredV6(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := migrationTransport(t).Dial(ctx, l.Addr(), ct, &Config{EnableMultipath: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Migrate(ctx, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}); err != nil {
		t.Fatal(err)
	}
	opened := client.LocalAddr()
	second, err := client.OpenPath(ctx, 1, &net.UDPAddr{IP: net.IPv6loopback}, net.UDPAddrFromAddrPort(l.PreferredAddresses()[0]))
	if err != nil {
		t.Fatal(err)
	}
	awaitLocal(t, ctx, client, second.LocalAddr())
	awaitClosed(t, opened)
	sendOver(t, ctx, client, server)
}

// The same goes for the socket the connection was dialed on, once another is
// there to take its place.
func TestAutomaticMoveClosesFirstSocket(t *testing.T) {
	l, ct := preferredV6(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first := client.LocalAddr()
	second, err := client.OpenPath(ctx, 1, &net.UDPAddr{IP: net.IPv6loopback}, net.UDPAddrFromAddrPort(l.PreferredAddresses()[0]))
	if err != nil {
		t.Fatal(err)
	}
	awaitLocal(t, ctx, client, second.LocalAddr())
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	awaitClosed(t, first)
	sendOver(t, ctx, client, server)
}

// A path that has moved by itself to another path's socket and then switches
// away leaves that socket to its own path, which can still close.
func TestSwitchFromAnotherPathsSocket(t *testing.T) {
	l, ct := preferredV6(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	move := func(tr *Transport) {
		t.Helper()
		path, err := client.AddPath(tr)
		if err != nil {
			t.Fatal(err)
		}
		if err := path.Probe(ctx); err != nil {
			t.Fatal(err)
		}
		if err := path.Switch(); err != nil {
			t.Fatal(err)
		}
	}
	move(migrationTransport(t))
	second, err := client.OpenPath(ctx, 1, &net.UDPAddr{IP: net.IPv6loopback}, net.UDPAddrFromAddrPort(l.PreferredAddresses()[0]))
	if err != nil {
		t.Fatal(err)
	}
	awaitLocal(t, ctx, client, second.LocalAddr())
	socket, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Fatal(err)
	}
	six := &Transport{Conn: socket}
	t.Cleanup(func() { six.Close(); socket.Close() })
	move(six)
	if err := second.Close(); err != nil {
		t.Fatal("closing the other path:", err)
	}
}

// Closing a path twice is no error when the connection's primary path has
// moved to its socket, which is then the last one.
func TestPathCloseTwice(t *testing.T) {
	l, ct := preferredV6(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	first := client.LocalAddr()
	path, err := client.AddPath(migrationTransport(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := path.Probe(ctx); err != nil {
		t.Fatal(err)
	}
	if err := path.Switch(); err != nil {
		t.Fatal(err)
	}
	second, err := client.OpenPath(ctx, 1, &net.UDPAddr{IP: net.IPv6loopback}, net.UDPAddrFromAddrPort(l.PreferredAddresses()[0]))
	if err != nil {
		t.Fatal(err)
	}
	awaitLocal(t, ctx, client, second.LocalAddr())
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	awaitClosed(t, first)
	if err := second.Close(); err != nil {
		t.Fatal("again:", err)
	}
	if err := context.Cause(client.Context()); err != nil {
		t.Fatal(err)
	}
}

// Closing a path leaves its socket to another connection that came in on it.
func TestPathCloseSparesVisitor(t *testing.T) {
	ct, st := dialTLS(t)
	cfg := &Config{EnableMultipath: true}
	l, err := ListenAddr("127.0.0.1:0", st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tr := migrationTransport(t)
	own, err := tr.Listen(st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	client, err := tr.Dial(ctx, l.Addr(), ct, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.OpenPath(ctx, 1, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, l.Addr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	addr := second.LocalAddr()
	visitor, err := DialAddr(ctx, addr.String(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer visitor.CloseWithError(0, "")
	host, err := own.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	sendOver(t, ctx, visitor, host)
	sendOver(t, ctx, host, visitor)
	host.CloseWithError(0, "")
	awaitClosed(t, addr)
	sendOver(t, ctx, client, server)
}

// An OpenPath that fails leaves its socket open if the connection has moved to
// the server's preferred address on it meanwhile.
func TestFailedOpenPathKeepsUsedSocket(t *testing.T) {
	l, ct := preferredV6(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	silent, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	first := client.LocalAddr()
	opening, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() {
		_, err := client.OpenPath(opening, 1, &net.UDPAddr{IP: net.IPv6loopback}, silent.LocalAddr().(*net.UDPAddr))
		result <- err
	}()
	for {
		if _, _, begun := client.PathAddresses(1); begun && client.LocalAddr().String() != first.String() {
			break
		}
		select {
		case err := <-result:
			t.Fatal("OpenPath returned", err)
		case <-ctx.Done():
			t.Fatal("no move")
		case <-time.After(time.Millisecond):
		}
	}
	stop()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if path, ok := client.PathContext(1); !ok || path.Err() == nil {
		t.Fatal("the failed path goes on")
	}
	sendOver(t, ctx, client, server)
	awaitClosed(t, first)
}

// Closing a Transport ends only the path that moved to it while another path
// works.
func TestClosedTransportLeavesOtherPath(t *testing.T) {
	ct, st := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", st, &Config{EnableMultipath: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.OpenPath(ctx, 1, bind, l.Addr().(*net.UDPAddr)); err != nil {
		t.Fatal(err)
	}
	extra := migrationTransport(t)
	path, err := client.AddPath(extra)
	if err != nil {
		t.Fatal(err)
	}
	if err := path.Probe(ctx); err != nil {
		t.Fatal(err)
	}
	if err := path.Switch(); err != nil {
		t.Fatal(err)
	}
	sendOver(t, ctx, client, server)
	if err := extra.Close(); err != nil {
		t.Fatal(err)
	}
	// The server learns of it although the client has nothing else to send.
	sendOver(t, ctx, server, client)
	sendOver(t, ctx, client, server)
}

// A path whose Transport has closed can still move to one held ready, whether
// another path works or is only being opened.
func TestClosedTransportStillSwitches(t *testing.T) {
	for _, opened := range []bool{true, false} {
		t.Run(fmt.Sprintf("opened=%v", opened), func(t *testing.T) {
			ct, st := dialTLS(t)
			l, err := ListenAddr("127.0.0.1:0", st, &Config{EnableMultipath: true})
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
			client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: bind})
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseWithError(0, "")
			server, err := l.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			move := func() (*Transport, *Path) {
				t.Helper()
				tr := migrationTransport(t)
				path, err := client.AddPath(tr)
				if err != nil {
					t.Fatal(err)
				}
				if err := path.Probe(ctx); err != nil {
					t.Fatal(err)
				}
				return tr, path
			}
			first, path := move()
			if err := path.Switch(); err != nil {
				t.Fatal(err)
			}
			sendOver(t, ctx, client, server)
			_, next := move()
			if opened {
				if _, err := client.OpenPath(ctx, 1, bind, l.Addr().(*net.UDPAddr)); err != nil {
					t.Fatal(err)
				}
			} else {
				silent, err := net.ListenUDP("udp4", bind)
				if err != nil {
					t.Fatal(err)
				}
				defer silent.Close()
				opening, stop := context.WithCancel(ctx)
				defer stop()
				go client.OpenPath(opening, 1, bind, silent.LocalAddr().(*net.UDPAddr))
				for begun := false; !begun; time.Sleep(time.Millisecond) {
					if ctx.Err() != nil {
						t.Fatal("OpenPath hasn't begun")
					}
					_, _, begun = client.PathAddresses(1)
				}
			}
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			if opened {
				sendOver(t, ctx, client, server)
			} else {
				time.Sleep(20 * time.Millisecond)
			}
			if err := next.Switch(); err != nil {
				t.Fatal(err)
			}
			sendOver(t, ctx, client, server)
			sendOver(t, ctx, server, client)
		})
	}
}

// A failed OpenPath doesn't hand what its path carried to one whose Transport
// has closed meanwhile, when another path works.
func TestFailedOpenPathPassesOverClosedTransport(t *testing.T) {
	ct, st := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", st, &Config{EnableMultipath: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableMultipath: true, LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.OpenPath(ctx, 1, bind, l.Addr().(*net.UDPAddr)); err != nil {
		t.Fatal(err)
	}
	extra := migrationTransport(t)
	path, err := client.AddPath(extra)
	if err != nil {
		t.Fatal(err)
	}
	if err := path.Probe(ctx); err != nil {
		t.Fatal(err)
	}
	if err := path.Switch(); err != nil {
		t.Fatal(err)
	}
	sendOver(t, ctx, client, server)
	silent, err := net.ListenUDP("udp4", bind)
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	opening, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() {
		_, err := client.OpenPath(opening, 2, bind, silent.LocalAddr().(*net.UDPAddr))
		result <- err
	}()
	for begun := false; !begun; time.Sleep(time.Millisecond) {
		if ctx.Err() != nil {
			t.Fatal("OpenPath hasn't begun")
		}
		_, _, begun = client.PathAddresses(2)
	}
	if err := extra.Close(); err != nil {
		t.Fatal(err)
	}
	stop()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	sendOver(t, ctx, client, server)
}
