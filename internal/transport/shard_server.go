package transport

import (
	"crypto/rand"
	"errors"
	"net"

	"github.com/getlantern/photon/internal/token"
)

// shardPacketQueue is each shard's receive queue depth. At 8 shards on the
// scoreboard (docs/benchmarks/SCOREBOARD.md), bulk transfer ran 119-129 MB/s
// with 256 slots against 64-122 MB/s with the unsharded runtime's 64, while
// 100 concurrent connections ran about the same. Dropping instead of waiting
// at the reader measured no better and loses the socket buffer's slack.
// Dialed connections keep 64: each has its own runtime, and idle memory
// counts there.
const shardPacketQueue = 256

// serverShards is a listener's set of owner runtimes behind one socket reader
// (docs/SHARDING.md). The first runtime reads the socket and hands each
// datagram to the shard its destination connection ID routes to; every shard
// owns its connections, timers and sends, and writes to the shared socket
// itself. It is immutable after construction.
type serverShards struct {
	router  shardRouter
	servers []*UDPServer
}

// owner returns the runtime a datagram routes to. Datagrams with no routable
// destination ID go to the first, which reads the socket.
func (g *serverShards) owner(datagram []byte) *UDPServer {
	if shard, ok := g.router.route(datagram); ok {
		return g.servers[shard]
	}
	return g.servers[0]
}

// endpointShard is an endpoint's place among a listener's shards.
type endpointShard struct {
	router shardRouter
	index  int
}

// generator returns a connection ID generator whose IDs route to this shard,
// so the server ID chosen at admission and every NEW_CONNECTION_ID it issues
// later bring the peer's packets back to the connection's owner.
func (s *endpointShard) generator(length int) func() ([]byte, error) {
	return func() ([]byte, error) { return s.router.generateShardCID(length, s.index, nil) }
}

// accepts reports whether cid routes to this shard.
func (s *endpointShard) accepts(cid []byte) bool { return s.router.shardOf(cid) == s.index }

// NewShardedUDPServer runs a listener as shards owner runtimes behind a single
// reader of socket. It builds every shard's endpoint itself, from one config,
// one set of Retry tokens and one capacity, so the shards cannot disagree on
// anything a client may meet on two of them: a Retry's new ID or a NEW_TOKEN
// token can bring a client back on another shard. The shards share the
// listener's admission limits and accept queue, and each issues connection
// IDs that route back to it, so a connection's packets always reach its owner.
//
// Sharding covers the plain listener case: one socket, photon's own
// connection ID generator, no preferred addresses and no multipath. Peer
// address changes on that socket still work, since routing follows IDs, not
// addresses. A stateless reset the peer sends carries a random ID that can
// hash to any shard; a shard that can neither authenticate a datagram nor
// match it to a reset token of its own hands it to the one shard holding its
// token, if any (shardResetIndex). Use NewServerEndpoint and NewUDPServer
// otherwise.
//
// It returns the reader's runtime, which accepts for every shard
// (AcceptOwned names each connection's owner) and closes them all. On error,
// the socket remains with the caller.
func NewShardedUDPServer(socket *net.UDPConn, config Config, tokens *token.RetryTokens, capacity, shards int) (*UDPServer, error) {
	if shards < 1 || shards > maxRequestedShards {
		return nil, errors.New("quic: invalid shard count")
	}
	if shards > 1 {
		switch {
		case config.GenerateConnectionID != nil:
			return nil, errors.New("quic: sharding requires photon's connection ID generator")
		case len(config.PreferredAddresses) != 0 || config.EnableMultipath || config.multipathCapacity > 0:
			return nil, errors.New("quic: sharding does not support preferred addresses or multipath")
		}
	}
	endpoints := make([]*ServerEndpoint, shards)
	closeEndpoints := func() {
		for _, e := range endpoints {
			if e != nil {
				e.Close()
			}
		}
	}
	for i := range endpoints {
		e, err := NewServerEndpoint(config, tokens, capacity)
		if err != nil {
			closeEndpoints()
			return nil, err
		}
		endpoints[i] = e
	}
	if shards == 1 {
		s, err := NewUDPServer(socket, endpoints[0])
		if err != nil {
			closeEndpoints()
		}
		return s, err
	}
	first := endpoints[0]
	cidLength := first.router.cidLength
	if cidLength < minShardedCIDLength {
		closeEndpoints()
		return nil, errors.New("quic: sharding requires connection IDs of at least two bytes")
	}
	router := newShardRouter(len(endpoints), cidLength)
	servers := make([]*UDPServer, len(endpoints))
	for i, e := range endpoints {
		s, err := buildPacketServer([]net.PacketConn{socket}, e, false)
		if err != nil {
			closeEndpoints()
			return nil, err
		}
		// One reader feeds every shard and waits whenever the shard a datagram
		// routes to is full, so a deeper queue per shard keeps one busy shard
		// from stalling the rest as often. Nothing has started, so replacing
		// the queue races no one.
		s.packets = newReceiveQueue(shardPacketQueue)
		servers[i] = s
	}
	// Nothing runs yet, so linking cannot race any owner.
	group := &serverShards{router: router, servers: servers}
	resets := newShardResetIndex()
	var resetKey [32]byte
	if _, err := rand.Read(resetKey[:]); err != nil {
		closeEndpoints()
		return nil, err
	}
	for i, s := range servers {
		e := s.endpoint
		e.shard = &endpointShard{router: router, index: i}
		e.router.resetIndex = newResetTokenIndexKey(resetKey)
		e.router.resetIndex.shared, e.router.resetIndex.shard = resets, i
		s.resetHandoffs = make(chan receivedUDP, shardResetQueue)
		e.router.limits = first.router.limits
		e.accepts = first.accepts
		s.accepts = first.accepts
		s.shards, s.shardIndex = group, i
		if i > 0 {
			// Only the first reads the socket; the rest finish when its reader does.
			s.readers.Store(0)
			s.readerDone = servers[0].readerDone
		}
	}
	for _, s := range servers {
		s.labelID = newLabelID()
	}
	reader := servers[0]
	for local, sock := range reader.sockets {
		go reader.readSocket(sock, local, reader.packets)
	}
	for _, s := range servers {
		go s.run(s.packets)
	}
	return reader, nil
}

// defaultAdmissionCIDLength is the length of photon's own server connection IDs.
const defaultAdmissionCIDLength = 8

// ListenerShardCount is how many shards to run a listener using photon's
// connection IDs on: requested, capped at the supported maximum, or, when
// requested is zero or less, one per available CPU up to maxShards.
func ListenerShardCount(requested int) int {
	return shardCount(max(requested, 0), defaultAdmissionCIDLength)
}

// ShardCount reports how many owner shards this runtime's listener runs.
func (s *UDPServer) ShardCount() int { return len(s.group()) }
