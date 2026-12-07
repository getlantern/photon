package transport

import (
	"context"
	"errors"
	"net/netip"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// tooBigQuote is the start of a short-header packet path id sent: the first
// byte and one of the peer's connection IDs for the path.
func tooBigQuote(t *testing.T, c *Conn, id uint64) []byte {
	t.Helper()
	for cid, binding := range c.multipath.peerByCID {
		if binding.path == id {
			return append(append([]byte{0x40}, cid...), 1, 2, 3)
		}
	}
	t.Fatal("no peer CID for path", id)
	return nil
}

func tooBigNotice(peer netip.AddrPort, limit int, quoted []byte) *packetTooBig {
	n := &packetTooBig{peer: peer, limit: limit}
	n.n = copy(n.quoted[:], quoted)
	return n
}

var (
	tooBigLocal = netip.MustParseAddrPort("192.0.2.1:443")
	tooBigPeer  = netip.MustParseAddrPort("192.0.2.2:443")
)

// A Packet Too Big above the confirmed size lowers the search's bound and
// drops the attempt it answers: the next, smaller probe goes at once rather
// than after three losses.
func TestPacketTooBigNarrowsSearch(t *testing.T) {
	for _, version := range []wire.Version{wire.Version1, wire.Version2} {
		e, c, _ := mtuWriteEndpointPair(t, version, 1500)
		defer e.Close()
		now := time.Unix(101, 0)
		out, err := e.NextDatagram(now)
		if err != nil || out == nil || out.mtu == nil || len(out.Data) != 1350 {
			t.Fatalf("probe output: %+v %v", out, err)
		}
		a := c.multipath.paths[1].application
		if got := e.handlePacketTooBig(tooBigLocal, tooBigNotice(tooBigPeer, 1300, tooBigQuote(t, c, 1)), now); got != c {
			t.Fatal("message not applied")
		}
		m := a.mtu
		if m.upper != 1300 || m.pending || m.candidate != 0 || m.confirmed != 1200 || a.mtuTooBig != 1 {
			t.Fatalf("search after message: %+v", *m)
		}
		out, err = e.NextDatagram(now)
		if err != nil || out == nil || out.mtu == nil || len(out.Data) != 1250 {
			t.Fatalf("next probe should be 1250 at once: %+v %v", out, err)
		}
	}
}

// A Packet Too Big below the confirmed size means that size no longer fits:
// the path falls back to the minimum, the address pair's size is dropped,
// and the reported limit is probed at once.
func TestPacketTooBigShrinksConfirmedSize(t *testing.T) {
	e, c, _ := mtuWriteEndpointPair(t, wire.Version1, 1500)
	defer e.Close()
	a := c.multipath.paths[1].application
	a.mtu.confirmed = 1425
	pair, _ := mtuPairOf(a)
	c.multipath.mtuPairs = []mtuPairSize{{pair, 1425}}
	now := time.Unix(101, 0)
	if e.handlePacketTooBig(tooBigLocal, tooBigNotice(tooBigPeer, 1300, tooBigQuote(t, c, 1)), now) != c {
		t.Fatal("message not applied")
	}
	m := a.mtu
	if m.confirmed != 1200 || m.upper != 1300 || a.mtuTooBig != 1 {
		t.Fatalf("search after message: %+v", *m)
	}
	if len(c.multipath.mtuPairs) != 0 {
		t.Fatal("address pair kept a size that no longer fits")
	}
	out, err := e.NextDatagram(now)
	if err != nil || out == nil || out.mtu == nil || len(out.Data) != 1300 {
		t.Fatalf("next probe should be the reported 1300: %+v %v", out, err)
	}
}

// Only a message about a datagram this path sent changes it: the addresses
// must be the path's and the quote must carry one of its peer's CIDs.
func TestPacketTooBigValidation(t *testing.T) {
	quote := func(c *Conn) []byte { return tooBigQuote(t, c, 1) }
	long := func(c *Conn) []byte {
		short := quote(c)
		cid := short[1 : len(short)-3]
		return append(append([]byte{0xc0, 0, 0, 0, 1, byte(len(cid))}, cid...), 0)
	}
	for _, tc := range []struct {
		name    string
		local   netip.AddrPort
		peer    netip.AddrPort
		limit   int
		quoted  func(*Conn) []byte
		applied bool
	}{
		{"matching", tooBigLocal, tooBigPeer, 1300, quote, true},
		{"wildcard socket", netip.MustParseAddrPort("0.0.0.0:443"), tooBigPeer, 1300, quote, true},
		{"long header", tooBigLocal, tooBigPeer, 1300, long, true},
		{"long header with another CID length", tooBigLocal, tooBigPeer, 1300, func(c *Conn) []byte { q := long(c); q[5]++; return q }, false},
		{"other peer address", tooBigLocal, netip.MustParseAddrPort("192.0.2.3:443"), 1300, quote, false},
		{"other peer port", tooBigLocal, netip.MustParseAddrPort("192.0.2.2:444"), 1300, quote, false},
		{"other local port", netip.MustParseAddrPort("192.0.2.1:444"), tooBigPeer, 1300, quote, false},
		{"other local address", netip.MustParseAddrPort("192.0.2.9:443"), tooBigPeer, 1300, quote, false},
		{"unknown CID", tooBigLocal, tooBigPeer, 1300, func(*Conn) []byte { return []byte{0x40, 9, 9, 9, 9, 9, 9, 9, 9, 9} }, false},
		{"truncated quote", tooBigLocal, tooBigPeer, 1300, func(c *Conn) []byte { q := quote(c); return q[:len(q)-5] }, false},
		{"empty quote", tooBigLocal, tooBigPeer, 1300, func(*Conn) []byte { return nil }, false},
		{"below 1200", tooBigLocal, tooBigPeer, 1199, quote, false},
		{"not below the bound", tooBigLocal, tooBigPeer, 1500, quote, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, c, _ := mtuWriteEndpointPair(t, wire.Version1, 1500)
			defer e.Close()
			a := c.multipath.paths[1].application
			e.handlePacketTooBig(tc.local, tooBigNotice(tc.peer, tc.limit, tc.quoted(c)), time.Unix(101, 0))
			if applied := a.mtu.upper == tc.limit && a.mtuTooBig == 1; applied != tc.applied {
				t.Fatalf("applied = %v, want %v (upper %d)", applied, tc.applied, a.mtu.upper)
			}
			if !tc.applied && (a.mtu.upper != 1500 || a.mtuTooBig != 0) {
				t.Fatal("rejected message changed the search")
			}
		})
	}
}

// Anyone can send ICMP, and each message is checked against every
// connection, so an endpoint matches at most packetTooBigRate a second.
func TestPacketTooBigRateLimit(t *testing.T) {
	e, c, _ := mtuWriteEndpointPair(t, wire.Version1, 1500)
	defer e.Close()
	a := c.multipath.paths[1].application
	now := time.Unix(101, 0)
	quote := tooBigQuote(t, c, 1)
	for i := range packetTooBigRate + 1 {
		e.handlePacketTooBig(tooBigLocal, tooBigNotice(tooBigPeer, 1450-i, quote), now.Add(time.Duration(i)*time.Millisecond))
	}
	if a.mtuTooBig != packetTooBigRate || a.mtu.upper != 1450-packetTooBigRate+1 {
		t.Fatalf("applied %d, upper %d", a.mtuTooBig, a.mtu.upper)
	}
	e.handlePacketTooBig(tooBigLocal, tooBigNotice(tooBigPeer, 1300, quote), now.Add(time.Second))
	if a.mtuTooBig != packetTooBigRate+1 || a.mtu.upper != 1300 {
		t.Fatal("a new second's message was not applied")
	}
}

// A message reaches every owner behind the socket's reader, and the owner's
// receive loop applies it.
func TestPacketTooBigDelivery(t *testing.T) {
	e, c, _ := mtuWriteEndpointPair(t, wire.Version1, 1500)
	defer e.Close()
	other := &UDPServer{packets: newReceiveQueue(8)}
	owner := &UDPServer{endpoint: e, packets: newReceiveQueue(8)}
	reader := &UDPServer{shards: &serverShards{servers: []*UDPServer{other, owner}}}
	reader.deliverPacketTooBig(tooBigLocal, *tooBigNotice(tooBigPeer, 1300, tooBigQuote(t, c, 1)))
	if other.packets.len() != 1 {
		t.Fatal("not every shard got the message")
	}
	p, ok := owner.packets.pop()
	if !ok || p.tooBig == nil {
		t.Fatal("owner got no message")
	}
	var touched *Conn
	var wakeAll bool
	if !owner.handleReceivedTouching(context.Background(), p, func(c *Conn) { touched = c }, &wakeAll) {
		t.Fatal("owner stopped")
	}
	if touched != c || c.multipath.paths[1].application.mtu.upper != 1300 {
		t.Fatal("owner did not apply the message")
	}
}

// A path whose size is fixed (discovery disabled) never probes, so a Packet
// Too Big below that size takes the reported limit at once rather than
// leaving the path at the minimum.
func TestPacketTooBigFixedSize(t *testing.T) {
	e, c, _ := mtuWriteEndpointPair(t, wire.Version1, 1500)
	defer e.Close()
	a := c.multipath.paths[1].application
	a.mtu.fixed, a.mtu.confirmed = true, 1452
	if e.handlePacketTooBig(tooBigLocal, tooBigNotice(tooBigPeer, 1372, tooBigQuote(t, c, 1)), time.Unix(101, 0)) != c {
		t.Fatal("message not applied")
	}
	if a.mtu.confirmed != 1372 || a.mtu.upper != 1372 {
		t.Fatalf("fixed size after message: %+v", *a.mtu)
	}
}

// The reader fans each message out to every shard only within the rate, so
// a flood costs the shards' queues no more than the owners would match.
func TestPacketTooBigFanOutRate(t *testing.T) {
	queue := newReceiveQueue(4 * packetTooBigRate)
	reader := &UDPServer{packets: queue}
	for range packetTooBigRate + 5 {
		reader.deliverPacketTooBig(tooBigLocal, *tooBigNotice(tooBigPeer, 1300, nil))
	}
	if queue.len() != packetTooBigRate {
		t.Fatalf("queued %d, want %d", queue.len(), packetTooBigRate)
	}
}

// A connection handed off to another owner still sends on this socket, so
// a Packet Too Big about it goes to every handoff destination with a route
// through this socket, once each, and a forwarded one isn't forwarded again.
func TestPacketTooBigReachesHandoffDestinations(t *testing.T) {
	e, c, _ := mtuWriteEndpointPair(t, wire.Version1, 1500)
	defer e.Close()
	destination, elsewhere, gone := newPacketHandoff(), newPacketHandoff(), newPacketHandoff()
	revoked := &handoffRoute{target: gone, local: tooBigLocal}
	revoked.revoked.Store(true)
	e.router.forwardRegistrations = map[*handoffRoute]struct{}{
		{target: destination, local: tooBigLocal}:                            {},
		{target: destination, local: tooBigLocal}:                            {},
		{target: elsewhere, local: netip.MustParseAddrPort("192.0.2.1:444")}: {},
		revoked: {},
	}
	defer func() { e.router.forwardRegistrations = nil }()
	s := &UDPServer{endpoint: e}
	var wakeAll bool
	notice := tooBigNotice(tooBigPeer, 1300, tooBigQuote(t, c, 1))
	s.handleReceivedTouching(context.Background(), receivedUDP{local: tooBigLocal, tooBig: notice}, func(*Conn) {}, &wakeAll)
	if len(destination.packets) != 1 || len(elsewhere.packets) != 0 || len(gone.packets) != 0 {
		t.Fatalf("forwarded %d, %d to another socket's route, %d to a revoked one", len(destination.packets), len(elsewhere.packets), len(gone.packets))
	}
	p := <-destination.packets
	if !p.forwarded || p.tooBig == nil || p.tooBig.limit != 1300 || p.local != tooBigLocal {
		t.Fatalf("forwarded message %+v", p)
	}
	s.handleReceivedTouching(context.Background(), p, func(*Conn) {}, &wakeAll)
	if len(destination.packets) != 0 {
		t.Fatal("a forwarded message was forwarded again")
	}
}

// A probe written through another owner's socket completes later. A Packet
// Too Big that withdraws its attempt in between leaves the write's EMSGSIZE
// withdrawing the probe, not removing the connection.
func TestPacketTooBigBeforeForeignProbeCompletes(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		e, c, _, out := ownedOutboundFixture(t, v, "probe")
		if out.mtu == nil || out.mtu.confirm || len(out.Data) != 1350 {
			t.Fatalf("not a discovery probe: %+v", out.mtu)
		}
		r, _ := NewRouter(8, 4)
		w := newPacketWriter(r)
		defer w.close()
		ticket, err := w.reserve(&handoffRoute{router: r})
		if err != nil {
			t.Fatal(err)
		}
		p, err := beginForeignWrite(ticket, out, nil)
		if err != nil {
			t.Fatal(err)
		}
		*out = Outbound{}
		now := time.Unix(102, 0)
		if e.handlePacketTooBig(tooBigLocal, tooBigNotice(tooBigPeer, 1300, tooBigQuote(t, c, 1)), now) != c {
			t.Fatal("message not applied")
		}
		(<-w.writes).complete(0, syscall.EMSGSIZE)
		retained, result, ok := p.poll()
		if !ok || !errors.Is(result.err, syscall.EMSGSIZE) {
			t.Fatal(result, ok)
		}
		e.HandleWriteError(retained, result.err, now)
		a := c.multipath.paths[1].application
		if c.closed || a.sent.BytesInFlight != 0 || a.mtu.upper != 1300 {
			t.Fatalf("closed %v, in flight %d, upper %d", c.closed, a.sent.BytesInFlight, a.mtu.upper)
		}
	}
}

// On a wildcard socket the reader takes the local address from the
// message's packet info, so it matches only the path whose datagram it
// quotes: another local address on the same port is someone else's.
func TestPacketTooBigWildcardUsesSource(t *testing.T) {
	for _, tc := range []struct {
		name    string
		source  netip.Addr
		applied bool
	}{
		{"the path's address", tooBigLocal.Addr(), true},
		{"another address on the port", netip.MustParseAddr("192.0.2.9"), false},
		{"no packet info", netip.Addr{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, c, _ := mtuWriteEndpointPair(t, wire.Version1, 1500)
			defer e.Close()
			s := &UDPServer{endpoint: e, packets: newReceiveQueue(8)}
			notice := tooBigNotice(tooBigPeer, 1300, tooBigQuote(t, c, 1))
			notice.source = tc.source
			s.deliverPacketTooBig(netip.AddrPortFrom(netip.IPv4Unspecified(), tooBigLocal.Port()), *notice)
			p, ok := s.packets.pop()
			if !ok {
				t.Fatal("not queued")
			}
			var wakeAll bool
			s.handleReceivedTouching(context.Background(), p, func(*Conn) {}, &wakeAll)
			if applied := c.multipath.paths[1].application.mtu.upper == 1300; applied != tc.applied {
				t.Fatalf("applied = %v, want %v", applied, tc.applied)
			}
		})
	}
}
