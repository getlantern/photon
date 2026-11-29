package transport

import (
	"errors"
	"net"
)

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

// NewShardedUDPServer runs a listener as one owner per endpoint behind a
// single reader of socket. The endpoints must be freshly constructed by
// NewServerEndpoint with identical configuration, holding no connections; they
// come to share the first one's admission limits and accept queue. Each shard
// issues connection IDs that route back to it, so a connection's packets
// always reach its owner.
//
// Sharding covers the plain listener case: one socket, photon's own
// connection ID generator, no preferred addresses and no multipath. Peer
// address changes on that socket still work, since routing follows IDs, not
// addresses. Stateless resets the peer sends to a server connection reach
// only the shard their random ID hashes to. Use one endpoint otherwise.
//
// It returns the reader's runtime, which accepts for every shard
// (AcceptOwned names each connection's owner) and closes them all. On error,
// the socket and endpoints remain with the caller.
func NewShardedUDPServer(socket *net.UDPConn, endpoints []*ServerEndpoint) (*UDPServer, error) {
	if len(endpoints) == 1 {
		return NewUDPServer(socket, endpoints[0])
	}
	if len(endpoints) == 0 || len(endpoints) > maxRequestedShards {
		return nil, errors.New("quic: invalid shard count")
	}
	first := endpoints[0]
	if first == nil {
		return nil, errors.New("quic: invalid UDP server")
	}
	cidLength := first.router.cidLength
	if cidLength < minShardedCIDLength {
		return nil, errors.New("quic: sharding requires connection IDs of at least two bytes")
	}
	seen := make(map[*ServerEndpoint]bool, len(endpoints))
	for _, e := range endpoints {
		switch {
		case e == nil || e.closed || seen[e]:
			return nil, errors.New("quic: invalid UDP server")
		case e.clientOnly || e.runtime != nil || e.shard != nil || e.listenerClosed || e.listenerGeneration != 1 ||
			len(e.conns) != 0 || e.router.limits.routes.Load() != 0 || e.accepts.len() != 0:
			// Only an unattached endpoint on its first, open listener: a running
			// one would gain a second owner, and a closed one would close the
			// shared accept queue.
			return nil, errors.New("quic: shards must be fresh listener endpoints")
		case e.GenerateConnectionID != nil || e.config.GenerateConnectionID != nil:
			return nil, errors.New("quic: sharding requires photon's connection ID generator")
		case len(e.config.PreferredAddresses) != 0 || e.config.EnableMultipath || e.config.multipathCapacity > 0:
			return nil, errors.New("quic: sharding does not support preferred addresses or multipath")
		case e.router.cidLength != cidLength || e.router.capacity() != first.router.capacity():
			return nil, errors.New("quic: shards must share one configuration")
		case e.tokens != first.tokens || e.config.AddressTokens != first.config.AddressTokens || e.ResetKey != first.ResetKey:
			// A Retry's new ID, or a NEW_TOKEN token, can bring the client back
			// on another shard, which must accept what the first one issued.
			return nil, errors.New("quic: shards must share Retry, address-token and reset keys")
		}
		seen[e] = true
	}
	router := newShardRouter(len(endpoints), cidLength)
	servers := make([]*UDPServer, len(endpoints))
	for i, e := range endpoints {
		s, err := buildPacketServer([]net.PacketConn{socket}, e, false)
		if err != nil {
			for _, built := range servers[:i] {
				built.endpoint.runtime = nil
			}
			return nil, err
		}
		servers[i] = s
	}
	// Nothing runs yet, so linking cannot race any owner.
	group := &serverShards{router: router, servers: servers}
	for i, s := range servers {
		e := s.endpoint
		e.shard = &endpointShard{router: router, index: i}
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

// ListenerShardCount is how many shards NewShardedUDPServer can run for a
// listener using photon's connection IDs when requested asks for that many:
// requested capped at the supported maximum, and one when it is below two.
func ListenerShardCount(requested int) int {
	if requested < 2 {
		return 1
	}
	return shardCount(requested, defaultAdmissionCIDLength)
}
