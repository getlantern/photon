package transport

import (
	"context"

	"errors"
	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
	"net"
	"net/netip"
	"testing"
	"time"
)

// routedCID returns a CID the router routes to c.
func routedCID(t *testing.T, e *ServerEndpoint, c *Conn) []byte {
	t.Helper()
	for id, owner := range e.router.ids {
		if owner == c && len(id) == e.router.cidLength {
			return []byte(id)
		}
	}
	t.Fatal("no routed CID")
	return nil
}

// shortFor is a short-header datagram to cid, as far as routing reads it.
func shortFor(cid []byte) []byte {
	b := make([]byte, 1+len(cid)+30)
	b[0] = 0x40
	copy(b[1:], cid)
	return b
}

// The fast path serves a datagram only while everything the generic chain's
// routing read for its flow is unchanged: each guard, changed alone, sends
// the next datagram back to the generic chain.
func TestFastFlowGuards(t *testing.T) {
	peer := netip.MustParseAddrPort("192.0.2.1:4433")
	local := netip.MustParseAddrPort("192.0.2.9:443")
	for _, tc := range []struct {
		name   string
		change func(s *UDPServer, e *ServerEndpoint, c *Conn, p *receivedUDP)
	}{
		{"unchanged", func(*UDPServer, *ServerEndpoint, *Conn, *receivedUDP) {}},
		{"raw capture, QUIC bit set", func(s *UDPServer, _ *ServerEndpoint, _ *Conn, _ *receivedUDP) { s.nonQUIC = &nonQUICQueue{} }},
		{"other peer", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) {
			p.peer = netip.MustParseAddrPort("192.0.2.1:4434")
		}},
		{"other local", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) {
			p.local = netip.MustParseAddrPort("192.0.2.9:444")
		}},
		{"other CID", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) { p.data[1] ^= 0xff }},
		{"empty datagram", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) { p.data = nil }},
		{"truncated datagram", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) { p.data = p.data[:3] }},
		{"v6Only edited", func(_ *UDPServer, e *ServerEndpoint, _ *Conn, _ *receivedUDP) {
			e.v6Only = map[netip.AddrPort]bool{netip.MustParseAddrPort("[::]:443"): true}
		}},
		{"networks cleared", func(_ *UDPServer, e *ServerEndpoint, _ *Conn, _ *receivedUDP) { e.networks = nil }},
		{"ICMP", func(_ *UDPServer, _ *ServerEndpoint, _ *Conn, p *receivedUDP) { p.tooBig = &packetTooBig{} }},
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
			cid := routedCID(t, e, c)
			first := receivedUDP{local: local, peer: peer, data: shortFor(cid)}
			s.rememberFlow(c, &first)
			if s.flow.conn != c {
				t.Fatal("flow not remembered")
			}
			next := receivedUDP{local: local, peer: peer, data: shortFor(cid)}
			tc.change(s, e, c, &next)
			if got, want := s.fastFlow(&next), tc.name == "unchanged" || tc.name == "raw capture, QUIC bit set"; got != want {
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
	p := receivedUDP{local: netip.MustParseAddrPort("192.0.2.9:443"), peer: netip.MustParseAddrPort("192.0.2.1:4433"), data: shortFor(routedCID(t, e, c))}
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
		p := receivedUDP{local: netip.MustParseAddrPort("127.0.0.1:443"), peer: peer, data: shortFor(routedCID(t, e, c))}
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

// rememberFlow refuses what the fast path can't serve: a CID that no longer
// routes to the connection (receiving can retire it), a long header, and an
// endpoint with zero-length CIDs or without address-aware routing.
func TestRememberFlowRefuses(t *testing.T) {
	peer := netip.MustParseAddrPort("192.0.2.1:4433")
	local := netip.MustParseAddrPort("192.0.2.9:443")
	for _, tc := range []struct {
		name   string
		change func(e *ServerEndpoint, p *receivedUDP)
	}{
		{"CID no longer routed", func(_ *ServerEndpoint, p *receivedUDP) { p.data[1] ^= 0xff }},
		{"long header", func(_ *ServerEndpoint, p *receivedUDP) { p.data[0] = 0xc0 }},
		{"zero-length CIDs", func(e *ServerEndpoint, _ *receivedUDP) { e.router.cidLength = 0 }},
		{"no address-aware routing", func(e *ServerEndpoint, _ *receivedUDP) { e.networks = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, c := readyServerEndpoint(t, peer)
			e.networks = map[*Conn]*networkOwner{}
			s := &UDPServer{endpoint: e}
			p := receivedUDP{local: local, peer: peer, data: shortFor(routedCID(t, e, c))}
			tc.change(e, &p)
			s.rememberFlow(c, &p)
			if s.flow != (flowEntry{}) {
				t.Fatal("remembered a flow the fast path can't serve")
			}
		})
	}
}

// Authenticated datagrams through the owner's receive: the first, routed by
// the generic chain, remembers its flow; the next takes the fast path,
// counted once; one that fails to authenticate drops the flow.
func TestFastFlowThroughReceive(t *testing.T) {
	for _, owned := range []bool{false, true} {
		t.Run(map[bool]string{false: "no network owner", true: "network owner"}[owned], func(t *testing.T) { testFastFlowThroughReceive(t, owned) })
	}
}

// testFastFlowThroughReceive runs it without a network owner (the generic
// known-connection call) or with one (stage 2: receiveFlow's own path and the
// gated sync).
func testFastFlowThroughReceive(t *testing.T, owned bool) {
	peer := netip.MustParseAddrPort("192.0.2.1:4433")
	local := netip.MustParseAddrPort("192.0.2.9:443")
	client, c := testPair(t, wire.Version1)
	drivePair(t, client, c, false, false)
	codec, _ := token.NewRetryTokens([32]byte{8}, nil, time.Minute)
	e, err := NewServerEndpoint(Config{Version: wire.Version1, TLS: c.config.TLS}, codec, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.router.Add(c, peer); err != nil {
		t.Fatal(err)
	}
	e.conns = append(e.conns, c)
	if err := e.sync(c); err != nil {
		t.Fatal(err)
	}
	e.networks = map[*Conn]*networkOwner{}
	if owned {
		owner, err := newNetworkOwner(c, local, peer)
		if err != nil {
			t.Fatal(err)
		}
		e.networks[c] = owner
	}
	e.locals = map[netip.AddrPort]bool{local: true}
	s := &UDPServer{endpoint: e}
	touched := 0
	touch := func(*Conn) { touched++ }
	var wakeAll bool
	receive := func(pn uint64, corrupt bool) {
		t.Helper()
		data := makePeerPacket(t, client, applicationSpace, pn, wire.PingFrame{})
		if corrupt {
			data[len(data)-1] ^= 0xff
		}
		s.handleReceivedTouching(context.Background(), receivedUDP{local: local, peer: peer, data: data}, touch, &wakeAll)
	}
	auth, packets := c.authenticatedPackets, c.receivedTotals.packets
	receive(1000, false)
	if owned != (s.flow.owner != nil) {
		t.Fatal("flow owner", s.flow.owner != nil, "want", owned)
	}
	if c.authenticatedPackets != auth+1 || s.flow.conn != c || s.fastDatagrams != 0 {
		t.Fatalf("generic receive: authenticated %d, flow %v, fast %d", c.authenticatedPackets-auth, s.flow.conn == c, s.fastDatagrams)
	}
	receive(1001, false)
	if s.fastDatagrams != 1 || c.authenticatedPackets != auth+2 || c.receivedTotals.packets != packets+2 || touched != 2 {
		t.Fatalf("fast receive: fast %d, authenticated %d, counted %d, touched %d", s.fastDatagrams, c.authenticatedPackets-auth, c.receivedTotals.packets-packets, touched)
	}
	if owned && e.syncsSkipped != 1 {
		t.Fatalf("settled owned receive: syncs skipped %d, want 1", e.syncsSkipped)
	}
	failed := c.failedAuth
	receive(1002, true)
	if s.fastDatagrams != 2 || c.authenticatedPackets != auth+2 || s.flow != (flowEntry{}) || touched != 2 {
		t.Fatalf("failed open: fast %d, authenticated %d, flow kept %v, touched %d", s.fastDatagrams, c.authenticatedPackets-auth, s.flow.conn != nil, touched)
	}
	// Processed once: never retried through the generic chain.
	if c.failedAuth != failed+1 || c.receivedTotals.packets != packets+3 {
		t.Fatalf("failed open counted %d times against the limit, %d times received", c.failedAuth-failed, c.receivedTotals.packets-packets-2)
	}
	receive(1003, false)
	if s.fastDatagrams != 2 || s.flow.conn != c || c.receivedTotals.packets != packets+4 {
		t.Fatalf("after the failure the generic chain should route and remember again: fast %d", s.fastDatagrams)
	}
	if owned {
		// Something the sync acts on, an address token pending: the next
		// owned receive runs the sync, which issues it.
		tokens, err := token.NewAddressTokens([32]byte{3}, nil, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		c.config.AddressTokens = tokens
		skipped := e.syncsSkipped
		receive(1004, false)
		if s.fastDatagrams != 3 || e.syncsSkipped != skipped || !c.addressTokenIssued {
			t.Fatalf("owned receive needing a sync: fast %d, skipped %d, token issued %v", s.fastDatagrams, e.syncsSkipped-skipped, c.addressTokenIssued)
		}
	}
}

// A stateless reset on a cached flow takes the fast path, fails to
// authenticate, and still drains the connection: the shared handling below
// routing runs its reset check.
func TestFastFlowStatelessReset(t *testing.T) {
	peer := netip.MustParseAddrPort("192.0.2.1:4433")
	local := netip.MustParseAddrPort("192.0.2.9:443")
	client, c := testPair(t, wire.Version1)
	drivePair(t, client, c, false, false)
	codec, _ := token.NewRetryTokens([32]byte{8}, nil, time.Minute)
	e, err := NewServerEndpoint(Config{Version: wire.Version1, TLS: c.config.TLS}, codec, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.router.Add(c, peer); err != nil {
		t.Fatal(err)
	}
	e.conns = append(e.conns, c)
	if err := e.sync(c); err != nil {
		t.Fatal(err)
	}
	e.networks = map[*Conn]*networkOwner{}
	e.locals = map[netip.AddrPort]bool{local: true}
	s := &UDPServer{endpoint: e}
	var wakeAll bool
	s.handleReceivedTouching(context.Background(), receivedUDP{local: local, peer: peer, data: makePeerPacket(t, client, applicationSpace, 1000, wire.PingFrame{})}, func(*Conn) {}, &wakeAll)
	if s.flow.conn != c {
		t.Fatal("flow not remembered")
	}
	resetToken := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	current := c.peerIDs.active[c.peerIDs.current]
	current.token, current.hasToken, current.used = resetToken, true, true
	c.peerIDs.setActive(c.peerIDs.current, current)
	// The flow's own CID: the router holds several for c.
	reset := shortFor(s.flow.dcid[:s.flow.n])
	copy(reset[len(reset)-16:], resetToken[:])
	s.handleReceivedTouching(context.Background(), receivedUDP{local: local, peer: peer, data: reset}, func(*Conn) {}, &wakeAll)
	if s.fastDatagrams != 1 {
		t.Fatal("the reset didn't take the fast path")
	}
	if !c.Draining() || s.flow != (flowEntry{}) {
		t.Fatalf("draining %v, flow kept %v", c.Draining(), s.flow.conn != nil)
	}
}

// syncNeeded is false only while every action the endpoint's sync could take
// is a no-op; each one, made possible alone, makes it true.
func TestSyncNeeded(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(e *ServerEndpoint, c *Conn)
	}{
		{"settled", func(*ServerEndpoint, *Conn) {}},
		{"failed", func(_ *ServerEndpoint, c *Conn) { c.err = errors.New("x") }},
		{"closed", func(_ *ServerEndpoint, c *Conn) { c.closed = true }},
		{"closing", func(_ *ServerEndpoint, c *Conn) { c.closing = &closingState{} }},
		{"draining", func(_ *ServerEndpoint, c *Conn) { c.drainUntil = time.Unix(1, 0) }},
		{"route never synced here", func(_ *ServerEndpoint, c *Conn) { c.routeSync = routeSyncCache{} }},
		{"route synced on another router", func(_ *ServerEndpoint, c *Conn) { c.routeSync.router = &Router{} }},
		{"local IDs changed", func(_ *ServerEndpoint, c *Conn) { c.localIDs.highest++ }},
		{"forward registration", func(e *ServerEndpoint, _ *Conn) {
			e.router.forwardRegistrations = map[*handoffRoute]struct{}{{}: {}}
		}},
		{"reset tokens not synced", func(e *ServerEndpoint, _ *Conn) { e.router.resetIndex = newResetTokenIndexKey([32]byte{1}) }},
		{"reset key changed (production)", func(e *ServerEndpoint, c *Conn) {
			verifyResetSync = false
			e.router.resetIndex = newResetTokenIndexKey([32]byte{1})
			e.router.resetIndex.sync(c) // synced: the key matches
			if e.syncNeeded(c) {
				t.Fatal("a synced reset key needs a sync")
			}
			c.peerIDs.generation++ // a NEW_CONNECTION_ID
		}},
		{"not yet announced", func(e *ServerEndpoint, c *Conn) { delete(e.announced, c) }},
		{"address token pending", func(_ *ServerEndpoint, c *Conn) {
			tokens, err := token.NewAddressTokens([32]byte{2}, nil, time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			c.config.AddressTokens = tokens
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func(verify bool) { verifyResetSync = verify }(verifyResetSync)
			e, c := readyServerEndpoint(t, netip.MustParseAddrPort("192.0.2.1:4433"))
			if e.syncNeeded(c) {
				t.Fatal("a settled connection needs a sync")
			}
			tc.change(e, c)
			if got, want := e.syncNeeded(c), tc.name != "settled"; got != want {
				t.Fatalf("syncNeeded = %v, want %v", got, want)
			}
		})
	}
}

// A datagram on an owned cached flow that carries another local connection's
// reset token: the cached connection doesn't authenticate it, so receiveFlow
// offers it to the others' tokens, and that one drains.
func TestFastFlowResetForAnotherConnection(t *testing.T) {
	peer := netip.MustParseAddrPort("192.0.2.1:4433")
	local := netip.MustParseAddrPort("192.0.2.9:443")
	clientA, a := testPair(t, wire.Version1)
	drivePair(t, clientA, a, false, false)
	clientB, b := testPair(t, wire.Version1)
	drivePair(t, clientB, b, false, false)
	// Fixture handshakes share CIDs: give B its own routing identity.
	b.config.LocalCID = []byte("othercid")
	b.localIDs = newLocalIDs(b.config.LocalCID)
	b.config.OriginalDCID = []byte("otherorg") // a server routes its Initial alias too
	codec, _ := token.NewRetryTokens([32]byte{8}, nil, time.Minute)
	e, err := NewServerEndpoint(Config{Version: wire.Version1, TLS: a.config.TLS}, codec, 2)
	if err != nil {
		t.Fatal(err)
	}
	e.networks = map[*Conn]*networkOwner{}
	for _, c := range []*Conn{a, b} {
		if err := e.router.Add(c, peer); err != nil {
			t.Fatal(err)
		}
		e.conns = append(e.conns, c)
		if err := e.sync(c); err != nil {
			t.Fatal(err)
		}
		owner, err := newNetworkOwner(c, local, peer)
		if err != nil {
			t.Fatal(err)
		}
		e.networks[c] = owner
	}
	e.locals = map[netip.AddrPort]bool{local: true}
	s := &UDPServer{endpoint: e}
	var touchedB bool
	touch := func(c *Conn) {
		if c == b {
			touchedB = true
		}
	}
	var wakeAll bool
	s.handleReceivedTouching(context.Background(), receivedUDP{local: local, peer: peer, data: makePeerPacket(t, clientA, applicationSpace, 1000, wire.PingFrame{})}, touch, &wakeAll)
	if s.flow.conn != a || s.flow.owner == nil {
		t.Fatal("owned flow not remembered for A")
	}
	resetToken := [16]byte{9, 8, 7, 6, 5, 4, 3, 2, 1, 9, 8, 7, 6, 5, 4, 3}
	current := b.peerIDs.active[b.peerIDs.current]
	current.token, current.hasToken, current.used = resetToken, true, true
	b.peerIDs.setActive(b.peerIDs.current, current)
	reset := shortFor(s.flow.dcid[:s.flow.n])
	copy(reset[len(reset)-16:], resetToken[:])
	e.onReject = s.quiet.watch
	a.releaseSpareStorage()
	s.handleReceivedTouching(context.Background(), receivedUDP{local: local, peer: peer, data: reset}, touch, &wakeAll)
	// A tried to decode it, so A's storage is what needs releasing.
	if len(spareStorage(a)) == 0 || a.quietPlace <= 0 || a.quietActive {
		t.Fatal("A's storage", spareStorage(a), "place", a.quietPlace, "active", a.quietActive)
	}
	if s.fastDatagrams != 1 {
		t.Fatal("the reset didn't take the fast path")
	}
	if !b.Draining() || !touchedB {
		t.Fatalf("B draining %v, touched %v", b.Draining(), touchedB)
	}
	if a.Draining() || a.closed || s.flow != (flowEntry{}) {
		t.Fatalf("A draining %v closed %v, flow kept %v", a.Draining(), a.closed, s.flow.conn != nil)
	}
}
