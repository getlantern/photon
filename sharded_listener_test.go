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
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{ListenerShards: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if n := l.server.ShardCount(); n != 4 {
		t.Fatal("listener runs", n, "shards, want 4")
	}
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

// ListenerShards picks the shard count; zero is automatic, and listeners that
// cannot shard run one owner whatever was asked.
func TestListenerShardsConfig(t *testing.T) {
	_, serverTLS := dialTLS(t)
	if _, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{ListenerShards: -1}); err == nil {
		t.Fatal("accepted a negative shard count")
	}
	// Only listening reads the count, so a dial ignores even a bad one.
	if _, _, err := prepareConfig(&Config{ListenerShards: -1}); err != nil {
		t.Fatal("shared config preparation rejected the listener-only field", err)
	}
	automatic := transport.ListenerShardCount(listenShards)
	for requested, want := range map[int]int{0: automatic, 1: 1, 3: 3, 1000: 256} {
		l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{ListenerShards: requested})
		if err != nil {
			t.Fatal(err)
		}
		got := l.server.ShardCount()
		l.Close()
		if got != want {
			t.Fatal("ListenerShards", requested, "ran", got, "shards, want", want)
		}
	}
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{ListenerShards: 4, EnableMultipath: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if n := l.server.ShardCount(); n != 1 {
		t.Fatal("a multipath listener ran", n, "shards")
	}
}
