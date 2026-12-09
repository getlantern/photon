package transport

import (
	"context"
	"net"
	"net/netip"
	"runtime"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

// Every ID a shard's endpoint issues, at admission and in NEW_CONNECTION_ID
// frames afterwards, routes back to that shard.
func TestShardEndpointIssuesOwnIDs(t *testing.T) {
	for _, selected := range []bool{false, true} {
		t.Run(map[bool]string{false: "template", true: "configure-client"}[selected], func(t *testing.T) {
			testShardEndpointIssuesOwnIDs(t, selected)
		})
	}
}

// testShardEndpointIssuesOwnIDs checks a shard's connection, with the
// listener's config or one ConfigureClient selects.
func testShardEndpointIssuesOwnIDs(t *testing.T, selected bool) {
	const shards, index = 4, 2
	client, unused := testPair(t, wire.Version1)
	codec, _ := token.NewRetryTokens([32]byte{5}, nil, time.Minute)
	config := Config{Version: wire.Version1, TLS: unused.config.TLS, Parameters: wire.DefaultTransportParameters()}
	if selected {
		config.ConfigureClient = func(cfg Config, _ netip.AddrPort) (Config, error) {
			return Config{Version: cfg.Version, TLS: cfg.TLS, Parameters: cfg.Parameters}, nil
		}
	}
	e, err := NewServerEndpoint(config, codec, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	router := newShardRouter(shards, e.router.cidLength)
	e.shard = &endpointShard{router: router, index: index}
	peer := netip.MustParseAddrPort("192.0.2.1:1000")
	now := time.Unix(100, 0)
	var server *Conn
	for step := 0; step < 200 && !(server != nil && server.confirmed && client.confirmed); step++ {
		for _, raw := range drain(t, client, now) {
			c, response, err := e.HandleDatagram(context.Background(), raw, peer, now)
			if err != nil {
				t.Fatal(err)
			}
			if c != nil {
				server = c
			}
			if response != nil {
				if err := client.HandleDatagram(response.Data, now); err != nil {
					t.Fatal(err)
				}
			}
		}
		for {
			out, err := e.NextDatagram(now)
			if err != nil {
				t.Fatal(err)
			}
			if out == nil {
				break
			}
			if err := client.HandleDatagram(out.Data, now); err != nil {
				t.Fatal(err)
			}
		}
		now = now.Add(time.Millisecond)
	}
	if server == nil || !server.confirmed {
		t.Fatal("handshake through the shard endpoint did not complete")
	}
	// Admission registered the endpoint's router before the admitting
	// Initial could issue a CID.
	if server.config.admissionRouter != e.router {
		t.Fatal("admission didn't register the endpoint's router")
	}
	if got := router.shardOf(server.config.LocalCID); got != index {
		t.Fatal("admission ID routes to another shard", got)
	}
	if len(server.localIDs.active) < 2 {
		t.Fatal("no NEW_CONNECTION_ID IDs issued to check", len(server.localIDs.active))
	}
	// Its later IDs come from its non-repeating stream, filtered to the
	// shard, not remembered draws (cid_stream.go).
	if server.localIDs.ids.stream == nil || server.localIDs.ids.stream.accept == nil || len(server.localIDs.ids.issued) > 1 {
		t.Fatal("shard's IDs not from a filtered stream")
	}
	for seq, id := range server.localIDs.active {
		if got := router.shardOf(id.cid); got != index {
			t.Fatal("issued ID routes to another shard", seq, got)
		}
	}
}

func TestShardedServerRejectsUnsupportedConfigs(t *testing.T) {
	_, unused := testPair(t, wire.Version1)
	codec, _ := token.NewRetryTokens([32]byte{5}, nil, time.Minute)
	base := Config{Version: wire.Version1, TLS: unused.config.TLS, Parameters: wire.DefaultTransportParameters()}
	with := func(mutate func(*Config)) Config {
		c := base
		mutate(&c)
		return c
	}
	for name, tc := range map[string]struct {
		config Config
		shards int
	}{
		"no shards":       {base, 0},
		"too many shards": {base, maxRequestedShards + 1},
		"short IDs":       {with(func(c *Config) { c.AdmissionCIDLength = 1 }), 2},
		"custom generator": {with(func(c *Config) {
			c.AdmissionCIDLength = 8 // So only the generator, not the ID length, disqualifies it.
			c.GenerateConnectionID = func() ([]byte, error) { return make([]byte, 8), nil }
		}), 2},
		"multipath": {with(func(c *Config) { c.EnableMultipath = true }), 2},
	} {
		// A socket per case, so one wrongly accepted case can't break the rest.
		socket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewShardedUDPServer(socket, tc.config, codec, 4, tc.shards)
		if err == nil {
			s.Close()
			t.Fatal("accepted", name)
		}
		socket.Close()
	}
}

// Shards share the listener's limits and accept queue, each issues IDs for
// its own index, and closing the reader's runtime stops every shard.
func TestShardedServerSharesStateAndClosesTogether(t *testing.T) {
	_, unused := testPair(t, wire.Version1)
	codec, _ := token.NewRetryTokens([32]byte{5}, nil, time.Minute)
	socket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewShardedUDPServer(socket, Config{Version: wire.Version1, TLS: unused.config.TLS, Parameters: wire.DefaultTransportParameters()}, codec, 4, 3)
	if err != nil {
		t.Fatal(err)
	}
	shards := s.group()
	first := shards[0].endpoint
	if len(shards) != 3 || shards[0] != s {
		t.Fatal("reader's runtime is not the first of three shards")
	}
	for i, shard := range shards {
		e := shard.endpoint
		if e.runtime != shard || e.shard == nil || e.shard.index != i || shard.shardIndex != i {
			t.Fatal("shard identity not linked", i)
		}
		if shard.packets.capacity() != shardPacketQueue {
			t.Fatal("shard receive queue not deepened", i, shard.packets.capacity())
		}
		if e.router.limits != first.router.limits || e.accepts != s.accepts || shard.accepts != s.accepts {
			t.Fatal("shard does not share the listener's limits and accept queue", i)
		}
		// Built from one config, so everything a client can meet twice matches.
		if e.tokens != codec || e.config.Version != first.config.Version || e.config.AddressTokens != first.config.AddressTokens || e.router.capacity() != 4 {
			t.Fatal("shard configuration differs", i)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for i, shard := range shards {
		select {
		case <-shard.done:
		default:
			t.Fatal("shard still running after Close", i)
		}
		if !shard.endpoint.closed {
			t.Fatal("shard endpoint not closed", i)
		}
	}
}

func TestListenerShardCount(t *testing.T) {
	automatic := max(1, min(runtime.GOMAXPROCS(0), maxShards))
	for requested, want := range map[int]int{-1: automatic, 0: automatic, 1: 1, 2: 2, 8: 8, maxRequestedShards: maxRequestedShards, maxRequestedShards + 1: maxRequestedShards} {
		if got := ListenerShardCount(requested); got != want {
			t.Fatal("shard count", requested, got, want)
		}
	}
}
