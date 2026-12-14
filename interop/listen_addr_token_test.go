package interop

import (
	"context"
	"testing"
	"time"

	quic "github.com/getlantern/photon"
	upstream "github.com/quic-go/quic-go"
)

// ListenAddr sends no Retry, so a client's first connection arrives
// unverified; a NEW_TOKEN token from it verifies the next one, on the
// sharded listener ListenAddr builds by default.
func TestListenAddrVerifiesByToken(t *testing.T) {
	ct, st := tlsConfigs(t)
	verified := make(chan bool, 2)
	listener, err := quic.ListenAddr("127.0.0.1:0", st, &quic.Config{Versions: []quic.Version{quic.Version1}, GetConfigForClient: func(info *quic.ClientInfo) (*quic.Config, error) {
		verified <- info.AddrVerified
		return nil, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tokens := &observedTokenStore{TokenStore: upstream.NewLRUTokenStore(4, 4), stored: make(chan struct{}, 4)}
	cfg := &upstream.Config{Versions: []upstream.Version{upstream.Version1}, TokenStore: tokens}
	for round, want := range []bool{false, true} {
		c, err := dialUpstreamAddr(t, ctx, listener.Addr().String(), ct, cfg)
		if err != nil {
			t.Fatal(round, err)
		}
		accepted, err := listener.Accept(ctx)
		if err != nil {
			t.Fatal(round, err)
		}
		if got := <-verified; got != want {
			t.Fatalf("connection %d: AddrVerified %v, want %v", round, got, want)
		}
		if round == 0 {
			select {
			case <-tokens.stored:
			case <-ctx.Done():
				t.Fatal("no NEW_TOKEN token", ctx.Err())
			}
		}
		c.CloseWithError(0, "")
		accepted.CloseWithError(0, "")
	}
}
