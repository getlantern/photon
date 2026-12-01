package transport

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

func TestShardResetIndexOwners(t *testing.T) {
	x := newShardResetIndex()
	var a, b [sha256.Size]byte
	a[0], b[0] = 1, 2
	if _, ok, _ := x.other(a, 0); ok {
		t.Fatal("empty index named an owner")
	}
	x.add(a, 0)
	if _, ok, _ := x.other(a, 0); ok {
		t.Fatal("a shard was handed its own token")
	}
	x.add(a, 2)
	x.add(a, 2) // Two connections of shard 2 hold the same token.
	if shard, ok, selfHolds := x.other(a, 0); !ok || shard != 2 || !selfHolds {
		t.Fatal("single other holder not found, or self's holding missed", shard, ok, selfHolds)
	}
	if _, _, selfHolds := x.other(a, 1); selfHolds {
		t.Fatal("a shard holding nothing reported holding the token")
	}
	x.remove(a, 2)
	if shard, ok, _ := x.other(a, 0); !ok || shard != 2 {
		t.Fatal("holder count dropped too early", shard, ok)
	}
	x.add(a, 3)
	if _, ok, _ := x.other(a, 0); ok {
		t.Fatal("a token held by two other shards chose one")
	}
	x.remove(a, 3)
	x.remove(a, 2)
	x.remove(a, 0)
	if len(x.owners) != 0 {
		t.Fatal("removed keys retained", len(x.owners))
	}
	x.add(b, 1)
	x.remove(b, 1)
	x.remove(b, 1) // A stray removal must not underflow or resurrect the key.
	if len(x.owners) != 0 {
		t.Fatal("stray removal changed the index")
	}
}

// A stateless reset from a client carries a random destination ID, which can
// hash to a shard other than the one owning the connection. That shard hands
// it to the owner, which ends the connection with ErrStatelessReset.
func TestShardedServerDeliversPeerResetAcrossShards(t *testing.T) {
	clientTLS, serverTLS := testTLS(t)
	tokens, err := token.NewRetryTokens([32]byte{42}, nil, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	listen := func() *net.UDPConn {
		socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		return socket
	}
	server, err := NewShardedUDPServer(listen(), Config{Version: wire.Version1, TLS: serverTLS, Parameters: wire.DefaultTransportParameters()}, tokens, 4, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	local, err := NewClientOnlyEndpoint(8, 1)
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewUDPServer(listen(), local)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := NewConn(Config{Version: wire.Version1, TLS: clientTLS, LocalCID: []byte("client00"), PeerCID: []byte("original"), OriginalDCID: []byte("original"), Parameters: wire.DefaultTransportParameters()})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	serverAddr := server.Addr().(*net.UDPAddr).AddrPort()
	if err := client.Do(ctx, func(e *ServerEndpoint) error { return e.AddClient(c, serverAddr) }); err != nil {
		t.Fatal(err)
	}
	accepted, _, owner, err := server.AcceptOwned(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	// A token only counts once the server sends to its ID. Stand in for the
	// server switching to an ID the client issued with NEW_CONNECTION_ID, as
	// the forward-reset tests do, and let the router publish the token.
	var resetToken [16]byte
	if err := owner.WaitConn(ctx, accepted, func(e *ServerEndpoint) (bool, error) {
		for seq, id := range accepted.peerIDs.active {
			if id.hasToken {
				id.used = true
				accepted.peerIDs.setActive(seq, id)
				resetToken = id.token
				return true, e.router.Sync(accepted)
			}
		}
		return false, accepted.Err()
	}); err != nil {
		t.Fatal(err)
	}
	// Build a reset whose random ID routes to some other shard.
	reset := make([]byte, 40)
	for {
		if _, err := rand.Read(reset); err != nil {
			t.Fatal(err)
		}
		reset[0] = 0x40 | reset[0]&0x3f
		copy(reset[len(reset)-16:], resetToken[:])
		if server.shards.owner(reset) != owner {
			break
		}
	}
	// From any other address the token must not end the connection: the
	// owning shard checks the peer's address before the token.
	stranger := listen()
	defer stranger.Close()
	if _, err := stranger.WriteTo(reset, server.Addr()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := owner.Do(ctx, func(*ServerEndpoint) error { return accepted.Err() }); err != nil {
		t.Fatal("a reset from the wrong address ended the connection", err)
	}
	if _, err := client.WriteTo(reset, server.Addr()); err != nil {
		t.Fatal(err)
	}
	if err := owner.WaitConn(ctx, accepted, func(*ServerEndpoint) (bool, error) {
		return accepted.Err() != nil, nil
	}); err != nil {
		t.Fatal("the owning shard never saw the reset", err)
	}
	if err := accepted.Err(); !errors.Is(err, ErrStatelessReset) {
		t.Fatal("connection ended by something other than the reset", err)
	}
}

// A shard's token index tells the shared index about each token it gains and
// each it loses, whether the connection retires the ID or goes away.
func TestResetTokenIndexPublishesToShards(t *testing.T) {
	shared := newShardResetIndex()
	index := newResetTokenIndexKey([32]byte{1})
	index.shared, index.shard = shared, 3
	var token [16]byte
	token[0] = 9
	c := &Conn{peerIDs: &peerIDs{active: map[uint64]peerID{0: {used: true, hasToken: true, token: token}}}}
	key := index.key(token[:])
	index.sync(c)
	if shard, ok, _ := shared.other(key, 0); !ok || shard != 3 {
		t.Fatal("token not published", shard, ok)
	}
	c.peerIDs.setActive(0, peerID{hasToken: true, token: token}) // no longer used
	index.sync(c)
	if _, ok, _ := shared.other(key, 0); ok || len(shared.owners) != 0 {
		t.Fatal("token kept after its ID stopped counting")
	}
	c.peerIDs.setActive(0, peerID{used: true, hasToken: true, token: token})
	index.sync(c)
	index.remove(c)
	if _, ok, _ := shared.other(key, 0); ok || len(shared.owners) != 0 {
		t.Fatal("token kept after its connection went away")
	}
}

// A handoff transfers the datagram's buffer: it reports true exactly when the
// datagram is queued to the token's shard, and false, keeping the buffer with
// the caller, when that shard's queue is full or no other shard holds it.
func TestHandOffShardResetTransfersOnlyWhenQueued(t *testing.T) {
	shared := newShardResetIndex()
	servers := make([]*UDPServer, 2)
	for i := range servers {
		r, err := NewRouter(8, 4)
		if err != nil {
			t.Fatal(err)
		}
		r.resetIndex = newResetTokenIndexKey([32]byte{2})
		r.resetIndex.shared, r.resetIndex.shard = shared, i
		servers[i] = &UDPServer{endpoint: &ServerEndpoint{router: r}, shardIndex: i, resetHandoffs: make(chan receivedUDP, 1)}
	}
	group := &serverShards{router: newShardRouter(2, 8), servers: servers}
	for _, s := range servers {
		s.shards = group
	}
	datagram := make([]byte, 40)
	datagram[0] = 0x40
	datagram[len(datagram)-1] = 7
	p := receivedUDP{data: datagram}
	if servers[0].handOffShardReset(p) {
		t.Fatal("handed off a token no shard holds")
	}
	shared.add(servers[0].endpoint.router.resetIndex.key(datagram[len(datagram)-16:]), 1)
	if !servers[0].handOffShardReset(p) || len(servers[1].resetHandoffs) != 1 {
		t.Fatal("queued handoff not reported as taking the buffer")
	}
	if servers[0].handOffShardReset(p) || len(servers[1].resetHandoffs) != 1 {
		t.Fatal("a full queue took the datagram")
	}
	<-servers[1].resetHandoffs // Room again, so only the header can refuse the next one.
	long := append([]byte{0xc0}, datagram[1:]...)
	if servers[0].handOffShardReset(receivedUDP{data: long}) {
		t.Fatal("handed off a long-header packet")
	}
}

// A token that two eligible connections of this shard hold is ambiguous, as it
// would be with one owner, so it is not handed to a third connection's shard.
func TestHandOffShardResetRespectsLocalAmbiguity(t *testing.T) {
	shared := newShardResetIndex()
	servers := make([]*UDPServer, 2)
	for i := range servers {
		e, err := NewClientOnlyEndpoint(8, 4)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(e.Close)
		e.router.resetIndex = newResetTokenIndexKey([32]byte{3})
		e.router.resetIndex.shared, e.router.resetIndex.shard = shared, i
		servers[i] = &UDPServer{endpoint: e, shardIndex: i, resetHandoffs: make(chan receivedUDP, 4)}
	}
	group := &serverShards{router: newShardRouter(2, 8), servers: servers}
	for _, s := range servers {
		s.shards = group
	}
	var token [16]byte
	token[0] = 5
	peer := netip.MustParseAddrPort("192.0.2.9:443")
	holder := func(name string) *Conn {
		c := routeConn(t, name)
		c.peerIDs = &peerIDs{active: map[uint64]peerID{1: {used: true, hasToken: true, token: token}}}
		return c
	}
	local := servers[0].endpoint
	for _, name := range []string{"local001", "local002"} {
		if err := local.router.Add(holder(name), peer); err != nil {
			t.Fatal(err)
		}
	}
	shared.add(local.router.resetIndex.key(token[:]), 1) // A third holder on shard 1.
	datagram := make([]byte, 40)
	datagram[0] = 0x40
	copy(datagram[len(datagram)-16:], token[:])
	if servers[0].handOffShardReset(receivedUDP{data: datagram, peer: peer}) {
		t.Fatal("an ambiguous local token was handed to another shard")
	}
	// From an address neither local connection uses, nothing here is eligible,
	// so the token belongs to the other shard alone.
	if !servers[0].handOffShardReset(receivedUDP{data: datagram, peer: netip.MustParseAddrPort("192.0.2.10:443")}) {
		t.Fatal("a token no eligible local connection holds was not handed off")
	}
}

// A token two shards' connections hold is ambiguous listener-wide, wherever
// the reset lands: on either holder, its own match defers to the other, and on
// a third shard no handoff picks one. With one holder, the match stands.
func TestShardResetAmbiguityIndependentOfLandingShard(t *testing.T) {
	var token [16]byte
	token[0] = 6
	peer := netip.MustParseAddrPort("192.0.2.11:443")
	datagram := make([]byte, 40)
	datagram[0] = 0x40
	datagram[1] = 0xee // An ID no router knows.
	copy(datagram[len(datagram)-16:], token[:])
	build := func(t *testing.T, holders ...int) ([]*UDPServer, map[int]*Conn) {
		shared := newShardResetIndex()
		servers := make([]*UDPServer, 3)
		conns := make(map[int]*Conn)
		for i := range servers {
			e, err := NewClientOnlyEndpoint(8, 4)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(e.Close)
			e.router.resetIndex = newResetTokenIndexKey([32]byte{4})
			e.router.resetIndex.shared, e.router.resetIndex.shard = shared, i
			servers[i] = &UDPServer{endpoint: e, shardIndex: i, resetHandoffs: make(chan receivedUDP, 4)}
		}
		group := &serverShards{router: newShardRouter(3, 8), servers: servers}
		for _, s := range servers {
			s.shards = group
		}
		for _, i := range holders {
			c := routeConn(t, "holder0"+string(rune('0'+i)))
			c.peerIDs = &peerIDs{active: map[uint64]peerID{1: {used: true, hasToken: true, token: token}}}
			if err := servers[i].endpoint.router.Add(c, peer); err != nil {
				t.Fatal(err)
			}
			conns[i] = c
		}
		return servers, conns
	}
	now := time.Unix(10, 0)

	servers, _ := build(t, 0, 1)
	for _, landing := range []int{0, 1} {
		e := servers[landing].endpoint
		if c, known := e.router.Route(datagram, peer); c != nil || !known {
			t.Fatal("holder shard routed a reset other shards also match", landing, c != nil, known)
		}
		if c, ambiguous := e.localResetMatch(datagram, netip.AddrPort{}, peer, now, nil); c != nil || !ambiguous {
			t.Fatal("holder shard's fallback matched a token held elsewhere", landing)
		}
	}
	if servers[2].handOffShardReset(receivedUDP{data: datagram, peer: peer}) {
		t.Fatal("a third shard handed off a token two shards hold")
	}

	servers, conns := build(t, 0)
	if c, known := servers[0].endpoint.router.Route(datagram, peer); c != conns[0] || !known {
		t.Fatal("sole holder did not route its reset")
	}
	if !servers[2].handOffShardReset(receivedUDP{data: datagram, peer: peer}) || len(servers[0].resetHandoffs) != 1 {
		t.Fatal("a token one shard holds was not handed to it")
	}
}
