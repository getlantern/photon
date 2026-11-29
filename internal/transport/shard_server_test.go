package transport

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

// Every ID a shard's endpoint issues, at admission and in NEW_CONNECTION_ID
// frames afterwards, routes back to that shard.
func TestShardEndpointIssuesOwnIDs(t *testing.T) {
	const shards, index = 4, 2
	client, unused := testPair(t, wire.Version1)
	codec, _ := token.NewRetryTokens([32]byte{5}, nil, time.Minute)
	e, err := NewServerEndpoint(Config{Version: wire.Version1, TLS: unused.config.TLS, Parameters: wire.DefaultTransportParameters()}, codec, 4)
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
	if got := router.shardOf(server.config.LocalCID); got != index {
		t.Fatal("admission ID routes to another shard", got)
	}
	if len(server.localIDs.active) < 2 {
		t.Fatal("no NEW_CONNECTION_ID IDs issued to check", len(server.localIDs.active))
	}
	for seq, id := range server.localIDs.active {
		if got := router.shardOf(id.cid); got != index {
			t.Fatal("issued ID routes to another shard", seq, got)
		}
	}
}

func TestShardedServerRejectsUnsupportedEndpoints(t *testing.T) {
	_, unused := testPair(t, wire.Version1)
	codec, _ := token.NewRetryTokens([32]byte{5}, nil, time.Minute)
	fresh := func(t *testing.T, mutate func(*Config)) *ServerEndpoint {
		cfg := Config{Version: wire.Version1, TLS: unused.config.TLS, Parameters: wire.DefaultTransportParameters()}
		if mutate != nil {
			mutate(&cfg)
		}
		e, err := NewServerEndpoint(cfg, codec, 4)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(e.Close)
		return e
	}
	short := fresh(t, func(c *Config) { c.AdmissionCIDLength = 1 })
	custom := fresh(t, nil)
	custom.GenerateConnectionID = func() ([]byte, error) { return make([]byte, 8), nil }
	busy := fresh(t, nil)
	busy.accepts.push(new(Conn), busy)
	same := fresh(t, nil)
	closed := fresh(t, nil)
	closed.CloseListener(time.Unix(1, 0))
	attached := fresh(t, nil)
	attached.runtime = new(UDPServer)
	otherCodec, _ := token.NewRetryTokens([32]byte{6}, nil, time.Minute)
	otherTokens, err := NewServerEndpoint(Config{Version: wire.Version1, TLS: unused.config.TLS, Parameters: wire.DefaultTransportParameters()}, otherCodec, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(otherTokens.Close)
	addressTokens, _ := token.NewAddressTokens([32]byte{7}, nil, time.Hour)
	otherAddress := fresh(t, func(c *Config) { c.AddressTokens = addressTokens })
	otherReset := fresh(t, nil)
	otherReset.ResetKey = new(ResetKey)
	for name, set := range map[string][]*ServerEndpoint{
		"closed listener":   {closed, fresh(t, nil)},
		"already attached":  {fresh(t, nil), attached},
		"other Retry key":   {fresh(t, nil), otherTokens},
		"other address key": {fresh(t, nil), otherAddress},
		"other reset key":   {fresh(t, nil), otherReset},
		"none":              nil,
		"short IDs":         {short, fresh(t, func(c *Config) { c.AdmissionCIDLength = 1 })},
		"custom generator":  {fresh(t, nil), custom},
		"not fresh":         {fresh(t, nil), busy},
		"duplicate":         {same, same},
		"mixed lengths":     {fresh(t, nil), fresh(t, func(c *Config) { c.AdmissionCIDLength = 12 })},
	} {
		// A socket per case, so one wrongly accepted case can't break the rest.
		socket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		s, err := NewShardedUDPServer(socket, set)
		socket.Close()
		if err == nil {
			s.Close()
			t.Fatal("accepted", name)
		}
	}
	for _, e := range []*ServerEndpoint{short, custom, busy, same, closed, otherTokens, otherAddress, otherReset} {
		if e.runtime != nil || e.shard != nil {
			t.Fatal("rejected endpoint was modified")
		}
	}
}

// Shards share the listener's limits and accept queue, each issues IDs for
// its own index, and closing the reader's runtime stops every shard.
func TestShardedServerSharesStateAndClosesTogether(t *testing.T) {
	_, unused := testPair(t, wire.Version1)
	codec, _ := token.NewRetryTokens([32]byte{5}, nil, time.Minute)
	endpoints := make([]*ServerEndpoint, 3)
	for i := range endpoints {
		e, err := NewServerEndpoint(Config{Version: wire.Version1, TLS: unused.config.TLS, Parameters: wire.DefaultTransportParameters()}, codec, 4)
		if err != nil {
			t.Fatal(err)
		}
		endpoints[i] = e
	}
	socket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewShardedUDPServer(socket, endpoints)
	if err != nil {
		t.Fatal(err)
	}
	shards := s.group()
	if len(shards) != 3 || shards[0] != s {
		t.Fatal("reader's runtime is not the first of three shards")
	}
	for i, shard := range shards {
		e := shard.endpoint
		if e.runtime != shard || e.shard == nil || e.shard.index != i || shard.shardIndex != i {
			t.Fatal("shard identity not linked", i)
		}
		if e.router.limits != endpoints[0].router.limits || e.accepts != s.accepts || shard.accepts != s.accepts {
			t.Fatal("shard does not share the listener's limits and accept queue", i)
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
	for requested, want := range map[int]int{-1: 1, 0: 1, 1: 1, 2: 2, 8: 8, maxRequestedShards: maxRequestedShards, maxRequestedShards + 1: maxRequestedShards} {
		if got := ListenerShardCount(requested); got != want {
			t.Fatal("shard count", requested, got, want)
		}
	}
}
