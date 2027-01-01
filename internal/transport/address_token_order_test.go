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
	if _, ok := space.queue[0].frame.(wire.HandshakeDoneFrame); !ok {
		t.Fatalf("first queued frame is %T, want HANDSHAKE_DONE", space.queue[0].frame)
	}
	if _, ok := space.queue[1].frame.(wire.NewTokenFrame); !ok {
		t.Fatalf("second queued frame is %T, want NEW_TOKEN", space.queue[1].frame)
	}
	if len(space.queue) != len(rest)+2 {
		t.Fatalf("%d frames queued, want %d", len(space.queue), len(rest)+2)
	}
	for i, item := range rest {
		if space.queue[i+2] != item {
			t.Fatalf("frame %d of the rest changed its place", i)
		}
	}
}

// A client that came with a token has shown its address, so the server's first
// flight brings the next one; without that, only the completed handshake does.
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
