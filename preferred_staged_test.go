package quic

import (
	"context"
	"fmt"
	"io"
	"net/netip"
	"testing"
	"time"
)

// TestPublicAddPathFollowsPreferredAddress: an AddPath handle taken right
// after Dial, as the automatic preferred-address migration runs, ends up
// probing and switching to the preferred address, and reports it. Probing it
// at once doesn't hold the migration back: the staged candidate moves with it.
func TestPublicAddPathFollowsPreferredAddress(t *testing.T) {
	for _, version := range []Version{Version1, Version2} {
		for _, probeFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%x/probe-first=%v", version, probeFirst), func(t *testing.T) {
				clientTLS, serverTLS := dialTLS(t)
				clientTLS.ServerName = "127.0.0.1"
				requested := netip.MustParseAddrPort("127.0.0.1:0")
				cfg := &Config{Versions: []Version{version}, PreferredAddresses: []netip.AddrPort{requested}}
				listener, err := ListenAddr(requested.String(), serverTLS, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer listener.Close()
				preferred := listener.PreferredAddresses()[0]
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				// The automatic migration races the handle. Redial until the
				// handle starts before it commits. For the probe that's best
				// effort: TestPreferredMigrationBesideStaged orders it exactly.
				handshake := listener.Addr().String()
				var (
					alternative *Transport
					client      *Conn
					path        *Path
					server      *Conn
				)
				for attempt := 0; ; attempt++ {
					if attempt == 10 {
						// Correct, but this run can't show the move.
						t.Skip("the preferred migration finished before AddPath on every dial")
					}
					var primary *Transport
					primary, alternative = migrationTransport(t), migrationTransport(t)
					client, err = primary.Dial(ctx, listener.Addr(), clientTLS, &Config{Versions: []Version{version}})
					if err != nil {
						t.Fatal(err)
					}
					path, err = client.AddPath(alternative)
					if err != nil {
						t.Fatal(err)
					}
					ordered := path.RemoteAddr().String() == handshake
					if probeFirst && ordered {
						ordered = client.RemoteAddr().String() == handshake
						if err := path.Probe(ctx); err != nil {
							t.Fatal("probe before the move", err)
						}
					}
					server, err = listener.Accept(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if ordered {
						break
					}
					client.CloseWithError(0, "")
				}
				defer client.CloseWithError(0, "")
				ticker := time.NewTicker(time.Millisecond)
				defer ticker.Stop()
				for client.RemoteAddr().String() != preferred.String() {
					select {
					case <-ctx.Done():
						t.Fatal("client did not migrate to the preferred address", ctx.Err())
					case <-ticker.C:
					}
				}
				if path.RemoteAddr().String() != preferred.String() {
					t.Fatal("handle reports", path.RemoteAddr(), "after the move to", preferred)
				}
				if err := path.Probe(ctx); err != nil {
					t.Fatal("probe", err)
				}
				if err := path.Switch(); err != nil {
					t.Fatal("switch", err)
				}
				if client.LocalAddr().String() != alternative.Conn.LocalAddr().String() || client.RemoteAddr().String() != preferred.String() {
					t.Fatal("switched to", client.LocalAddr(), client.RemoteAddr())
				}
				stream, err := client.OpenStreamSync(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := stream.Write([]byte("after switch")); err != nil {
					t.Fatal(err)
				}
				stream.Close()
				received, err := server.AcceptStream(ctx)
				if err != nil {
					t.Fatal(err)
				}
				received.SetReadDeadline(time.Now().Add(2 * time.Second))
				data, err := io.ReadAll(received)
				if err != nil || string(data) != "after switch" {
					t.Fatal("payload", string(data), err)
				}
				if server.RemoteAddr().String() != alternative.Conn.LocalAddr().String() {
					t.Fatal("server sees", server.RemoteAddr())
				}
			})
		}
	}
}
