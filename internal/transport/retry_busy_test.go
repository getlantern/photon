package transport

import (
	"context"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

// A RetryWhenBusy listener admits unvalidated clients without Retry until half
// its connection capacity is in use, then sends Retry, so spoofed Initials
// can take at most half the slots.
func TestRetryWhenBusy(t *testing.T) {
	for _, busyRetry := range []bool{false, true} {
		t.Run(fmt.Sprintf("RetryWhenBusy=%v", busyRetry), func(t *testing.T) {
			clientTLS, serverTLS := testTLS(t)
			codec, err := token.NewRetryTokens([32]byte{7}, nil, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			config := Config{Version: wire.Version1, TLS: serverTLS, Parameters: wire.DefaultTransportParameters(), RetryWhenBusy: busyRetry}
			config.VerifySourceAddress = func(netip.AddrPort) bool { return false }
			e, err := NewServerEndpoint(config, codec, 4)
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			now := time.Unix(100, 0)
			for i := range 4 {
				client, err := NewConn(Config{Version: wire.Version1, TLS: clientTLS, LocalCID: fmt.Appendf(nil, "client%02d", i), PeerCID: fmt.Appendf(nil, "origin%02d", i), OriginalDCID: fmt.Appendf(nil, "origin%02d", i), Parameters: wire.DefaultTransportParameters()})
				if err != nil {
					t.Fatal(err)
				}
				defer client.Close()
				if err := client.Start(context.Background()); err != nil {
					t.Fatal(err)
				}
				initial := drain(t, client, now)[0]
				peer := netip.AddrPortFrom(netip.MustParseAddr("192.0.2.1"), uint16(1000+i))
				conn, response, err := e.handleNetworkDatagram(context.Background(), initial, e.local, peer, now)
				if err != nil {
					t.Fatal(i, err)
				}
				wantRetry := busyRetry && i >= 2
				if wantRetry {
					if conn != nil || response == nil {
						t.Fatalf("client %d with %d of 4 slots taken: admitted without Retry", i, len(e.conns))
					}
					h, err := wire.ParseHeader(response.Data, 8)
					if err != nil || h.Type != wire.Retry {
						t.Fatalf("client %d: response is not a Retry: %v", i, err)
					}
					continue
				}
				if conn == nil || (response != nil && len(response.Data) > 0 && isRetry(response.Data)) {
					t.Fatalf("client %d with %d of 4 slots taken: not admitted directly", i, len(e.conns))
				}
			}
		})
	}
}

func isRetry(b []byte) bool {
	h, err := wire.ParseHeader(b, 8)
	return err == nil && h.Type == wire.Retry
}

// A capacity of one admits nothing without Retry: the one slot would
// otherwise go to the first spoofed Initial.
func TestRetryWhenBusyCapacityOne(t *testing.T) {
	limits := newListenerLimits(1)
	if !limits.busy() {
		t.Fatal("an empty one-slot listener admits without Retry")
	}
	for capacity, admitted := range map[int]int{2: 1, 3: 1, 4: 2, 1024: 512} {
		limits := newListenerLimits(capacity)
		n := 0
		for !limits.busy() {
			if !limits.reserveRoute() {
				t.Fatal("capacity exhausted")
			}
			n++
		}
		if n != admitted {
			t.Fatalf("capacity %d: %d admitted without Retry, want %d", capacity, n, admitted)
		}
	}
}
