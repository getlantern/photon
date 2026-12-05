package quic

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"
)

// TestPublicMigrateBesideStagedPath: Conn.Migrate runs while an AddPath
// handle holds a validated, staged candidate, and the handle can still Switch
// afterwards.
func TestPublicMigrateBesideStagedPath(t *testing.T) {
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
				primary, alternative := migrationTransport(t), migrationTransport(t)
				client, err := primary.Dial(ctx, listener.Addr(), ct, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer client.CloseWithError(0, "")
				server, err := listener.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				exchange := func(label string) {
					t.Helper()
					stream, err := client.OpenStreamSync(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := stream.Write([]byte(label)); err != nil {
						t.Fatal(err)
					}
					stream.Close()
					received, err := server.AcceptStream(ctx)
					if err != nil {
						t.Fatal(err)
					}
					received.SetReadDeadline(time.Now().Add(2 * time.Second))
					data, err := io.ReadAll(received)
					if err != nil || string(data) != label {
						t.Fatal("payload", label, string(data), err)
					}
					if server.RemoteAddr().String() != client.LocalAddr().String() {
						t.Fatal("server sees", server.RemoteAddr(), "client is on", client.LocalAddr())
					}
				}
				path, err := client.AddPath(alternative)
				if err != nil {
					t.Fatal(err)
				}
				if err := path.Probe(ctx); err != nil {
					t.Fatal("probe", err)
				}
				old := client.LocalAddr().String()
				if err := client.Migrate(ctx, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}); err != nil {
					t.Fatal("Migrate beside a staged path", err)
				}
				migrated := client.LocalAddr().String()
				if migrated == old || migrated == alternative.Conn.LocalAddr().String() {
					t.Fatal("Migrate address", old, migrated)
				}
				exchange("after migrate")
				if err := path.Switch(); err != nil {
					t.Fatal("Switch after Migrate", err)
				}
				if client.LocalAddr().String() != alternative.Conn.LocalAddr().String() {
					t.Fatal("Switch address", client.LocalAddr())
				}
				exchange("after switch")
			})
		}
	}
}
