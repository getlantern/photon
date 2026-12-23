package transport

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

// Path calls on an unconfirmed connection wait, and report why it ended if it
// ends first. AddPath also shows the wait ending at confirmation: the others go on
// to need peer connection IDs this pair lacks, and the public tests, which call
// them right after a dial, cover that.
func TestPathCallsWaitForConfirmation(t *testing.T) {
	bind := netip.MustParseAddrPort("127.0.0.1:0")
	for _, call := range []struct {
		name string
		run  func(ctx context.Context, s, source *UDPServer, c *Conn, remote netip.AddrPort) error
	}{
		{"AddPath", func(ctx context.Context, s, source *UDPServer, c *Conn, _ netip.AddrPort) error {
			_, err := s.AddMigrationPath(ctx, c, source)
			return err
		}},
		{"Migrate", func(ctx context.Context, s, _ *UDPServer, c *Conn, _ netip.AddrPort) error {
			return s.Migrate(ctx, c, bind)
		}},
		{"OpenPath", func(ctx context.Context, s, _ *UDPServer, c *Conn, remote netip.AddrPort) error {
			_, err := s.OpenPath(ctx, c, 1, bind, remote)
			return err
		}},
	} {
		for _, ends := range []bool{false, true} {
			name := call.name + "/ended"
			if !ends {
				if call.name != "AddPath" {
					continue
				}
				name = call.name + "/confirmed"
			}
			t.Run(name, func(t *testing.T) {
				maximum := uint64(3)
				client, template := negotiatedPathPair(t, wire.Version1, &maximum, &maximum)
				codec, err := token.NewRetryTokens([32]byte{17}, nil, time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				endpoint, err := NewServerEndpoint(template.config, codec, 4)
				if err != nil {
					t.Fatal(err)
				}
				listen := func() *net.UDPConn {
					t.Helper()
					socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { socket.Close() })
					return socket
				}
				serve := func(socket *net.UDPConn, e *ServerEndpoint) *UDPServer {
					t.Helper()
					s, err := NewUDPServer(socket, e)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { s.Close() })
					return s
				}
				serverSocket := listen()
				server := serve(serverSocket, endpoint)
				remote := serverSocket.LocalAddr().(*net.UDPAddr).AddrPort()
				clientEndpoint, err := NewClientEndpoint(client, remote)
				if err != nil {
					t.Fatal(err)
				}
				owner := serve(listen(), clientEndpoint)
				idle, err := NewClientOnlyEndpoint(len(client.config.LocalCID), 1)
				if err != nil {
					t.Fatal(err)
				}
				source := serve(listen(), idle)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if _, _, err := server.Accept(ctx); err != nil {
					t.Fatal(err)
				}
				if err := owner.Wait(ctx, func(*ServerEndpoint) (bool, error) { return client.confirmed && client.multipath != nil, nil }); err != nil {
					t.Fatal(err)
				}
				setConfirmed := func(confirmed bool) {
					t.Helper()
					if err := owner.Do(ctx, func(*ServerEndpoint) error { client.confirmed = confirmed; return nil }); err != nil {
						t.Fatal(err)
					}
				}
				setConfirmed(false)
				done := make(chan error, 1)
				go func() { done <- call.run(ctx, owner, source, client, remote) }()
				parkedCount(t, owner, 1)
				if !ends {
					setConfirmed(true)
					if err := <-done; err != nil {
						t.Fatal(err)
					}
					return
				}
				if err := owner.Do(ctx, func(e *ServerEndpoint) error {
					client.err = ErrIdleTimeout
					e.Remove(client)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := <-done; !errors.Is(err, ErrIdleTimeout) {
					t.Fatalf("got %v, want the idle timeout", err)
				}
			})
		}
	}
}
