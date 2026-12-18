package transport

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"
)

// The fast path serves a datagram only while everything the generic chain's
// routing read for its flow is unchanged: each guard, changed alone, sends
// the next datagram back to the generic chain.
func TestFastFlowGuards(t *testing.T) {
	peer := netip.MustParseAddrPort("192.0.2.1:4433")
	local := netip.MustParseAddrPort("192.0.2.9:443")
	short := func(e *ServerEndpoint, cid byte) []byte {
		b := make([]byte, 1+e.router.cidLength+30)
		b[0] = 0x40
		for i := 1; i <= e.router.cidLength; i++ {
			b[i] = cid
		}
		return b
	}
	for _, tc := range []struct {
		name   string
		change func(s *UDPServer, e *ServerEndpoint, c *Conn, p *receivedUDP)
	}{
		{"unchanged", func(*UDPServer, *ServerEndpoint, *Conn, *receivedUDP) {}},
		{"other peer", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) {
			p.peer = netip.MustParseAddrPort("192.0.2.1:4434")
		}},
		{"other local", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) {
			p.local = netip.MustParseAddrPort("192.0.2.9:444")
		}},
		{"other CID", func(_ *UDPServer, e *ServerEndpoint, _ *Conn, p *receivedUDP) { p.data = short(e, 2) }},
		{"long header", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) { p.data[0] = 0xc0 }},
		{"router IDs changed", func(_ *UDPServer, e *ServerEndpoint, _ *Conn, _ *receivedUDP) { e.router.idsVersion++ }},
		{"sockets changed", func(_ *UDPServer, e *ServerEndpoint, _ *Conn, _ *receivedUDP) { e.socketsVersion++ }},
		{"locals edited", func(_ *UDPServer, e *ServerEndpoint, _ *Conn, _ *receivedUDP) {
			e.locals[netip.MustParseAddrPort("192.0.2.10:443")] = true
		}},
		{"endpoint closed", func(_ *UDPServer, e *ServerEndpoint, _ *Conn, _ *receivedUDP) { e.closed = true }},
		{"foreign CID", func(_ *UDPServer, e *ServerEndpoint, _ *Conn, _ *receivedUDP) {
			e.router.foreignIDs = map[string]*handoffRoute{"x": nil}
		}},
		{"forward registration", func(_ *UDPServer, e *ServerEndpoint, _ *Conn, _ *receivedUDP) {
			e.router.forwardRegistrations = map[*handoffRoute]struct{}{{}: {}}
		}},
		{"raw capture, QUIC bit clear", func(s *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) {
			s.nonQUIC = &nonQUICQueue{}
			p.data[0] = 0x00
		}},
		{"connection closed", func(_ *UDPServer, _ *ServerEndpoint, c *Conn, _ *receivedUDP) { c.closed = true }},
		{"connection removed", func(s *UDPServer, _ *ServerEndpoint, c *Conn, _ *receivedUDP) { s.forgetFlow(c) }},
		{"socket error", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) { p.err = errors.New("x") }},
		{"forwarded", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) { p.forwarded = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, c := readyServerEndpoint(t, peer)
			e.networks = map[*Conn]*networkOwner{}
			e.locals = map[netip.AddrPort]bool{local: true}
			s := &UDPServer{endpoint: e}
			first := receivedUDP{local: local, peer: peer, data: short(e, 1)}
			s.rememberFlow(c, &first)
			if s.flow.conn != c {
				t.Fatal("flow not remembered")
			}
			next := receivedUDP{local: local, peer: peer, data: short(e, 1)}
			tc.change(s, e, c, &next)
			if got, want := s.fastFlow(&next), tc.name == "unchanged"; got != want {
				t.Fatalf("fastFlow = %v, want %v", got, want)
			}
		})
	}
}

// A removed connection is reachable through no remembered flow.
func TestFastFlowForgetsOnlyItsConnection(t *testing.T) {
	e, c := readyServerEndpoint(t, netip.MustParseAddrPort("192.0.2.1:4433"))
	e.networks = map[*Conn]*networkOwner{}
	s := &UDPServer{endpoint: e}
	p := receivedUDP{local: netip.MustParseAddrPort("192.0.2.9:443"), peer: netip.MustParseAddrPort("192.0.2.1:4433"), data: make([]byte, 1+e.router.cidLength+30)}
	p.data[0] = 0x40
	s.rememberFlow(c, &p)
	s.forgetFlow(&Conn{})
	if s.flow.conn != c {
		t.Fatal("forgot another connection's flow")
	}
	s.forgetFlow(c)
	if s.flow != (flowEntry{}) {
		t.Fatal("flow still holds the removed connection")
	}
}

// On a running owner, removing a connection clears its remembered flow
// through the owner's onRemove hook.
func TestFastFlowClearedOnRemove(t *testing.T) {
	sink, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	socket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	peer := sink.LocalAddr().(*net.UDPAddr).AddrPort()
	e, c := readyServerEndpoint(t, peer)
	s, err := NewUDPServer(socket, e)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var remembered, cleared bool
	if err := s.Do(ctx, func(e *ServerEndpoint) error {
		e.networks = map[*Conn]*networkOwner{}
		p := receivedUDP{local: netip.MustParseAddrPort("127.0.0.1:443"), peer: peer, data: make([]byte, 1+e.router.cidLength+30)}
		p.data[0] = 0x40
		s.rememberFlow(c, &p)
		remembered = s.flow.conn == c
		e.Remove(c)
		cleared = s.flow == (flowEntry{})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !remembered || !cleared {
		t.Fatalf("remembered %v, cleared on Remove %v", remembered, cleared)
	}
}
