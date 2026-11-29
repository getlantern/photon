package quic

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

// A sharded listener spreads its connections over its owners, and every
// accepted connection works through the owner its handle names.
func TestShardedListenerSpreadsConnections(t *testing.T) {
	saved := listenShards
	listenShards = 4
	defer func() { listenShards = saved }()
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const clients = 24
	var mu sync.Mutex
	owners := make(map[*transport.UDPServer]int)
	served := make(chan error, clients)
	go func() {
		for range clients {
			c, err := l.Accept(ctx)
			if err != nil {
				served <- err
				return
			}
			mu.Lock()
			owners[c.server]++
			mu.Unlock()
			go func() {
				s, err := c.AcceptStream(ctx)
				if err == nil {
					if _, err = io.Copy(s, s); err == nil {
						err = s.Close() // End the echo so the client's ReadAll returns.
					}
				}
				served <- err
			}()
		}
	}()

	var dialed sync.WaitGroup
	for i := range clients {
		dialed.Add(1)
		go func() {
			defer dialed.Done()
			c, err := DialAddr(ctx, l.Addr().String(), clientTLS, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.CloseWithError(0, "")
			s, err := c.OpenStreamSync(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			msg := []byte{byte(i), 1, 2, 3}
			if _, err := s.Write(msg); err != nil {
				t.Error(err)
				return
			}
			if err := s.Close(); err != nil {
				t.Error(err)
				return
			}
			got, err := io.ReadAll(s)
			if err != nil || string(got) != string(msg) {
				t.Error("echo through the connection's owner failed", got, err)
			}
		}()
	}
	dialed.Wait()
	for range clients {
		if err := <-served; err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(owners) < 2 {
		t.Fatalf("all %d connections landed on one owner of 4", clients)
	}
	for owner := range owners {
		if owner.Addr().String() != l.Addr().String() {
			t.Fatal("accepted connection names a runtime off the listener's socket")
		}
	}
}
