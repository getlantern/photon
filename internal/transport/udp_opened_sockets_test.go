package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// The sockets of a connection removed in the course of an owner's turn close
// though nothing wakes the owner again.
func TestOpenedSocketsCloseOnIdleOwner(t *testing.T) {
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
	client, server, cr, sr := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{ss}, cs, ss.LocalAddr().(*net.UDPAddr).AddrPort())
	// The last socket never closes alone. Migrate closes the first.
	if err := cr.addSocket(ctx, listen()); err != nil {
		t.Fatal(err)
	}
	if err := cr.Migrate(ctx, client, netip.MustParseAddrPort("127.0.0.1:0")); err != nil {
		t.Fatal(err)
	}
	// Nothing the server sends may wake the owner.
	if err := sr.Do(ctx, func(e *ServerEndpoint) error { e.Remove(server); return nil }); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	var opened netip.AddrPort
	if err := cr.Do(ctx, func(e *ServerEndpoint) error {
		opened = client.multipath.path(0).application.network.local
		// A writer's result that ends the connection is settled early in the
		// next turn, which is then the last until something else happens.
		w := newSocketWriter(cr.sockets[opened].(*net.UDPConn), cr.writerNotify)
		cr.writersMu.Lock()
		cr.writers = append(cr.writers, w)
		cr.writersMu.Unlock()
		app := client.multipath.path(0).application
		client.queuedWrites++
		w.post(writeCompletion{entry: &writeEntry{conn: client, sent: app.sent, network: app.network, pathEntry: true, peer: app.network.remote}, err: errors.New("write failed"), final: true}, true)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		s, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(opened))
		if err == nil {
			s.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("socket still open:", err)
		}
	}
}

// A socket that an unfinished Migrate or OpenPath may close is no spare for
// another.
func TestSpareSocket(t *testing.T) {
	old, next := netip.MustParseAddrPort("192.0.2.1:1"), netip.MustParseAddrPort("192.0.2.1:2")
	c := &Conn{}
	for _, tc := range []struct {
		name string
		by   openedSocket
		want bool
	}{
		{"primary path's", openedSocket{conn: c}, true},
		{"additional path's", openedSocket{conn: c, path: 1}, false},
		{"closed path's", openedSocket{conn: c, path: 1, closed: true}, true},
		{"pending", openedSocket{conn: c, pending: true}, false},
		{"connection gone", openedSocket{path: 1}, true},
		{"pending, connection gone", openedSocket{pending: true}, false},
	} {
		e := &ServerEndpoint{locals: map[netip.AddrPort]bool{old: true, next: true}}
		s := &UDPServer{opened: map[netip.AddrPort]openedSocket{old: {conn: c, path: 1}, next: tc.by}}
		if got := s.spareSocket(e, old); got != tc.want {
			t.Error(tc.name, got)
		}
		delete(s.opened, next)
		if !s.spareSocket(e, old) {
			t.Error("a socket nobody opened is no spare")
		}
	}
}

// A stopped owner, which a closed Transport keeps, holds on to no connection.
func TestStoppedOwnerForgetsOpenedSockets(t *testing.T) {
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
	client, _, cr, _ := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{ss}, cs, ss.LocalAddr().(*net.UDPAddr).AddrPort())
	if err := cr.Migrate(ctx, client, netip.MustParseAddrPort("127.0.0.1:0")); err != nil {
		t.Fatal(err)
	}
	// While it runs: a socket the path isn't on is left, unless a Migrate has
	// yet to move the path there.
	if err := cr.Do(ctx, func(e *ServerEndpoint) error {
		here, elsewhere := client.multipath.path(0).application.network.local, netip.MustParseAddrPort("127.0.0.1:1")
		if s := cr; s.socketLeft(e, here, openedSocket{conn: client}) || !s.socketLeft(e, elsewhere, openedSocket{conn: client}) || s.socketLeft(e, elsewhere, openedSocket{conn: client, pending: true}) {
			return errors.New("wrong sockets taken for left")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	cr.Close()
	<-cr.Done()
	if len(cr.opened) != 0 {
		t.Fatal("still recorded:", cr.opened)
	}
}

// A socket that is done with closes once its last use ends, even if that is a
// probe that failed, which nothing reports.
func TestOpenedSocketClosesAfterProbe(t *testing.T) {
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
	ss, cs, extra := listen(), listen(), listen()
	client, _, cr, _ := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{ss}, cs, ss.LocalAddr().(*net.UDPAddr).AddrPort())
	if err := cr.addOpened(ctx, extra, openedSocket{conn: client, path: 1, closed: true}); err != nil {
		t.Fatal(err)
	}
	address := extra.LocalAddr().(*net.UDPAddr).AddrPort()
	probe := &migrationCandidate{tuple: pathTuple{local: address}}
	// A use that lasts is looked at less and less often, to a limit.
	for _, wait := range []time.Duration{openedReview, 40 * time.Second} {
		if err := cr.Do(ctx, func(e *ServerEndpoint) error {
			app := client.multipath.path(0).application
			app.localMigrations = append(app.localMigrations, probe)
			cr.reviewSockets(e, wait)
			cr.reviewOpened = time.Now() // due
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := cr.Do(ctx, func(e *ServerEndpoint) error {
			client.multipath.path(0).application.removeLocalMigration(probe)
			if want := min(2*wait, time.Minute); cr.reviewWait != want {
				return fmt.Errorf("waits %v after %v", cr.reviewWait, wait)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := cr.Do(ctx, func(e *ServerEndpoint) error {
		app := client.multipath.path(0).application
		app.localMigrations = append(app.localMigrations, probe)
		cr.closeOpened(e)
		app.removeLocalMigration(probe) // before an output pass serves it
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Asking the owner would wake it: it has to look again by itself.
	open := func() bool {
		socket, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(address))
		if err == nil {
			socket.Close()
		}
		return err != nil
	}
	if !open() {
		t.Fatal("closed at once: the probe didn't hold it")
	}
	for start := time.Now(); open(); time.Sleep(20 * time.Millisecond) {
		if time.Since(start) > 5*openedReview {
			t.Fatal("still open")
		}
	}
}

// The application's own socket can't be closed here, so an owner that a path
// has left it for doesn't keep waking to try.
func TestBorrowedSocketIsNotReviewed(t *testing.T) {
	old, next := netip.MustParseAddrPort("192.0.2.1:1"), netip.MustParseAddrPort("192.0.2.1:2")
	for _, borrowed := range []bool{false, true} {
		c := &Conn{}
		c.publishPathAddress(0, pathTuple{local: next})
		e := &ServerEndpoint{router: &Router{entries: map[*Conn]connectionRoute{c: {}}}, closeWhenIdle: true, locals: map[netip.AddrPort]bool{old: true, next: true}}
		s := &UDPServer{primaryAddress: old}
		if borrowed {
			s.borrowedSocket = &net.UDPConn{}
		}
		s.leaveSocket(e, old, c, 0)
		if s.reviewOpened.IsZero() != borrowed {
			t.Errorf("borrowed=%t: next look at %v", borrowed, s.reviewOpened)
		}
	}
}

// The socket a client leaves stays open for late packets, closes unprompted
// after that, and earlier if the endpoint needs another.
func TestLeftSocketStaysBriefly(t *testing.T) {
	listen := func() *net.UDPConn {
		s, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	for _, full := range []bool{false, true} {
		t.Run(fmt.Sprintf("full=%t", full), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			ss, cs := listen(), listen()
			client, _, cr, _ := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{ss}, cs, ss.LocalAddr().(*net.UDPAddr).AddrPort())
			first := cs.LocalAddr().(*net.UDPAddr).AddrPort()
			stay := 400 * time.Millisecond
			if full {
				stay = time.Hour
			}
			// Long enough to look before it closes.
			if err := cr.Do(ctx, func(*ServerEndpoint) error {
				app := client.multipath.path(0).application
				app.leftFor, app.sent.RTT.Sampled = stay, false
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			open := func() (open bool) {
				t.Helper()
				if err := cr.Do(ctx, func(e *ServerEndpoint) error { open = e.locals[first]; return nil }); err != nil {
					t.Fatal(err)
				}
				return open
			}
			var other *net.UDPConn
			if full {
				// Other sockets take up all but two of the places.
				for range maxSockets - 2 {
					other = listen()
					if err := cr.addSocket(ctx, other); err != nil {
						t.Fatal(err)
					}
				}
			}
			start := time.Now()
			if err := cr.Migrate(ctx, client, netip.MustParseAddrPort("127.0.0.1:0")); err != nil {
				t.Fatal(err)
			}
			if !open() && time.Since(start) < stay {
				t.Fatal("closed at once")
			}
			if full {
				if err := cr.addSocket(ctx, other); !errors.Is(err, errDuplicateSocket) || !open() {
					t.Fatal("made room for a duplicate:", err)
				}
				if err := cr.addSocket(ctx, listen()); err != nil {
					t.Fatal("no room made:", err)
				}
				if open() {
					t.Fatal("still open")
				}
				return
			}
			// Look at the socket itself: asking the owner would wake it.
			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
				s, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(first))
				if err == nil {
					s.Close()
					return
				}
				if time.Now().After(deadline) {
					t.Fatal("socket still open:", err)
				}
			}
		})
	}
}

// A connection's move by itself closes the socket it leaves only on an endpoint
// for that connection alone: others keep it for the connections still to come.
func TestAutomaticMoveKeepsListeningSocket(t *testing.T) {
	listen := func() *net.UDPConn {
		s, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	for _, dedicated := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		ss, cs, given := listen(), listen(), listen()
		client, _, cr, _ := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{ss}, cs, ss.LocalAddr().(*net.UDPAddr).AddrPort())
		if err := cr.addSocket(ctx, given); err != nil {
			t.Fatal(err)
		}
		address := given.LocalAddr().(*net.UDPAddr).AddrPort()
		if err := cr.Do(ctx, func(e *ServerEndpoint) error {
			e.closeWhenIdle = dedicated
			e.movedFrom = append(e.movedFrom, movedPath{client, 0, address})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := cr.Do(ctx, func(e *ServerEndpoint) error {
			if e.locals[address] == dedicated {
				t.Errorf("dedicated=%t: open %t", dedicated, e.locals[address])
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// A failed attempt that waits for room to retire its connection ID doesn't hold
// its socket: a move by itself could take that up after the call has failed.
func TestFailedAttemptHoldsNoSocket(t *testing.T) {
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
	ss, cs, extra := listen(), listen(), listen()
	client, _, cr, _ := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{ss}, cs, ss.LocalAddr().(*net.UDPAddr).AddrPort())
	if err := cr.addOpened(ctx, extra, openedSocket{conn: client, pending: true}); err != nil {
		t.Fatal(err)
	}
	address := extra.LocalAddr().(*net.UDPAddr).AddrPort()
	if err := cr.Do(ctx, func(e *ServerEndpoint) error {
		app := client.multipath.path(0).application
		app.localMigrations = append(app.localMigrations, &migrationCandidate{tuple: pathTuple{local: address}, validation: pathValidation{state: PathValidationFailed}})
		cr.releaseOpened(e, address, false)
		if e.locals[address] {
			t.Error("still open")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
