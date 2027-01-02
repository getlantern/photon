package transport

import (
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

// A response queued before the handshake completes, more than the window holds,
// must not keep the address token and HANDSHAKE_DONE from leaving first: a client
// that closes when it has read the response would lose its token.
func TestHandshakeFollowUpsLeaveBeforeQueuedData(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	server.config.AddressTokens, _ = token.NewAddressTokens([32]byte{4}, nil, time.Hour)
	space := &server.spaces[applicationSpace]
	id, err := server.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if err := server.enqueue(applicationSpace, wire.PathResponseFrame{Data: [8]byte{1}}, 32); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if _, err := server.WriteStream(id, make([]byte, portableStreamPayload), false); err != nil {
			t.Fatal(err)
		}
	}
	if err := server.enqueue(applicationSpace, wire.MaxDataFrame{Maximum: 1 << 30}, 16); err != nil {
		t.Fatal(err)
	}
	rest := slices.Clone(space.queue)
	if err := server.enqueue(applicationSpace, wire.HandshakeDoneFrame{}, 1); err != nil {
		t.Fatal(err)
	}
	if err := server.IssueAddressToken(netip.MustParseAddrPort("192.0.2.1:1234"), time.Unix(100, 0)); err != nil {
		t.Fatal(err)
	}
	if space.queue[0] != rest[0] {
		t.Fatalf("first queued frame is %T, want the PATH_RESPONSE", space.queue[0].frame)
	}
	if _, ok := space.queue[1].frame.(wire.HandshakeDoneFrame); !ok {
		t.Fatalf("second queued frame is %T, want HANDSHAKE_DONE", space.queue[1].frame)
	}
	if _, ok := space.queue[2].frame.(wire.NewTokenFrame); !ok {
		t.Fatalf("third queued frame is %T, want NEW_TOKEN", space.queue[2].frame)
	}
	if len(space.queue) != len(rest)+2 {
		t.Fatalf("%d frames queued, want %d", len(space.queue), len(rest)+2)
	}
	for i, item := range rest[1:] {
		if space.queue[i+3] != item {
			t.Fatalf("frame %d of the rest changed its place", i+1)
		}
	}
}

// A client that came with a token has shown its address, so the server's first
// flight brings the next one; without that, it waits for the client's reply.
func TestAddressTokenInFirstFlight(t *testing.T) {
	for _, validated := range []bool{false, true} {
		client, server := testPair(t, wire.Version1)
		server.config.AddressTokens, _ = token.NewAddressTokens([32]byte{4}, nil, time.Hour)
		if validated {
			server.budget.Validate()
		}
		retry, _ := token.NewRetryTokens([32]byte{5}, nil, time.Minute)
		endpoint, err := NewServerEndpoint(server.config, retry, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer endpoint.Close()
		if err := endpoint.router.Add(server, netip.MustParseAddrPort("192.0.2.1:1234")); err != nil {
			t.Fatal(err)
		}
		endpoint.conns = append(endpoint.conns, server)
		now := time.Unix(100, 0)
		for _, packet := range drain(t, client, now) {
			if err := server.HandleDatagram(packet, now); err != nil {
				t.Fatal(err)
			}
		}
		if server.confirmed || server.writeKeys(applicationSpace) == nil {
			t.Fatal("want a server with 1-RTT keys that is still waiting for the client's Finished")
		}
		if err := endpoint.syncAt(server, now); err != nil {
			t.Fatal(err)
		}
		if server.addressTokenIssued != validated {
			t.Fatalf("address validated %v: token issued %v before the handshake completed", validated, server.addressTokenIssued)
		}
		if !validated {
			continue
		}
		var received []byte
		client.config.OnToken = func(data []byte, _ time.Time) { received = data }
		for _, packet := range drain(t, server, now) {
			if err := client.HandleDatagram(packet, now); err != nil {
				t.Fatal(err)
			}
		}
		if len(received) == 0 {
			t.Fatal("the server's first flight brought no address token")
		}
	}
}

// The handshake's completion itself puts HANDSHAKE_DONE ahead of a response
// written before the client's Finished arrived, with no address token involved.
func TestHandshakeCompletionLeavesBeforeQueuedData(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	now := time.Unix(100, 0)
	deliver := func(to *Conn, packets [][]byte) {
		t.Helper()
		for _, packet := range packets {
			if err := to.HandleDatagram(packet, now); err != nil {
				t.Fatal(err)
			}
		}
	}
	deliver(server, drain(t, client, now))
	deliver(client, drain(t, server, now))
	if server.confirmed {
		t.Fatal("the server completed without the client's Finished")
	}
	id, err := server.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if _, err := server.WriteStream(id, make([]byte, portableStreamPayload), false); err != nil {
			t.Fatal(err)
		}
	}
	deliver(server, drain(t, client, now))
	if !server.confirmed {
		t.Fatal("the handshake did not complete")
	}
	done, data := -1, -1
	for i, item := range server.spaces[applicationSpace].queue {
		switch item.frame.(type) {
		case wire.HandshakeDoneFrame:
			done = i
		case wire.StreamFrame:
			if data < 0 {
				data = i
			}
		}
	}
	if done < 0 || data < 0 || done > data {
		t.Fatalf("HANDSHAKE_DONE queued at %d, the response at %d", done, data)
	}
}

// With path 0 silent, a token issued late goes to another path, and leaves before
// the data queued there.
func TestAddressTokenLeavesFirstOnSurvivingPath(t *testing.T) {
	c, _, now := silencedPair(t, silentPTOs)
	if id, ok := c.survivingPath(^uint64(0)); !ok || id != 1 {
		t.Fatal("control frames go to path", id, ok)
	}
	space := c.multipath.path(1).application.space
	if len(space.queue) == 0 {
		t.Fatal("no data queued on the surviving path")
	}
	c.config.Server = true
	c.config.AddressTokens, _ = token.NewAddressTokens([32]byte{4}, nil, time.Hour)
	queued := slices.Clone(space.queue)
	if err := c.IssueAddressToken(netip.MustParseAddrPort("192.0.2.1:1234"), now); err != nil {
		t.Fatal(err)
	}
	if _, ok := space.queue[0].frame.(wire.NewTokenFrame); !ok {
		t.Fatalf("first frame queued on the surviving path is %T, want NEW_TOKEN", space.queue[0].frame)
	}
	if !slices.Equal(space.queue[1:], queued) {
		t.Fatal("the frames behind the token changed")
	}
}
