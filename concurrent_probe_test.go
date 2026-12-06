package quic

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestPublicConcurrentProbes: AddPath handles probing at once all validate
// within a round trip or two. The server answers each one's PATH_CHALLENGE,
// rather than only the tuple its migration slot tracks, which left the
// others waiting a one-second retransmission.
func TestPublicConcurrentProbes(t *testing.T) {
	for _, v := range []Version{Version1, Version2} {
		for _, mp := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/multipath=%v", v, mp), func(t *testing.T) {
				ct, st := dialTLS(t)
				cfg := &Config{Versions: []Version{v}, EnableMultipath: mp}
				listener, err := ListenAddr("127.0.0.1:0", st, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer listener.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				client, err := migrationTransport(t).Dial(ctx, listener.Addr(), ct, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer client.CloseWithError(0, "")
				if _, err := listener.Accept(ctx); err != nil {
					t.Fatal(err)
				}
				var paths []*Path
				for range 3 {
					path, err := client.AddPath(migrationTransport(t))
					if err != nil {
						t.Fatal(err)
					}
					paths = append(paths, path)
				}
				start := time.Now()
				done := make(chan error, len(paths))
				for _, path := range paths {
					go func() { done <- path.Probe(ctx) }()
				}
				for range paths {
					if err := <-done; err != nil {
						t.Fatal("probe", err)
					}
				}
				// One lost response costs a retransmission at least a second
				// later (the PTO floor), well past this.
				if elapsed := time.Since(start); elapsed > 700*time.Millisecond {
					t.Fatal("concurrent probes took", elapsed)
				}
			})
		}
	}
}
