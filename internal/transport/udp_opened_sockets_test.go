package transport

import (
	"context"
	"errors"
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

// A pending Migrate closes its socket if it fails, so the socket is no spare,
// even once its connection has gone.
func TestPendingSocketIsNoSpare(t *testing.T) {
	old, next := netip.MustParseAddrPort("192.0.2.1:1"), netip.MustParseAddrPort("192.0.2.1:2")
	e := &ServerEndpoint{locals: map[netip.AddrPort]bool{old: true, next: true}}
	for _, path := range []uint64{0, 1} {
		for _, left := range []bool{false, true} {
			s := &UDPServer{opened: map[netip.AddrPort]openedSocket{old: {path: 1}, next: {path: path, left: left, pending: true}}}
			if s.spareSocket(e, old) {
				t.Fatal("pending socket taken for a spare: path", path, "left", left)
			}
			s.opened[next] = openedSocket{path: path, left: left}
			if spare := s.spareSocket(e, old); spare != (left || path == 0) {
				t.Fatal("spare", spare, "path", path, "left", left)
			}
		}
	}
}
