package quic

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

// A blocked operation on one connection is retried for that connection's
// activity, not for every connection's: traffic on B, which shares A's
// listener socket, barely reruns a wait keyed to A. When every event woke
// every waiter, a server's cost per event grew with its connection count.
func TestWaitIgnoresOtherConnections(t *testing.T) {
	clientTLS, serverTLS := dialTLS(t)
	// Both connections must share one owner, which sharding would not ensure.
	// Path MTU discovery is off on both ends: its probes are A's own
	// activity, which this test doesn't measure, and on a slow runner they
	// alone could use up its allowance.
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{ListenerShards: 1, DisablePathMTUDiscovery: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	accepted := make(chan *Conn, 2)
	go func() {
		for {
			c, err := l.Accept(ctx)
			if err != nil {
				return
			}
			accepted <- c
		}
	}()
	dial := func() (*Conn, *Conn) {
		c, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{DisablePathMTUDiscovery: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.CloseWithError(0, "") })
		// One exchange so the server has the connection and the handshake is done.
		s, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		server := <-accepted
		ss, err := server.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(ss, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		return c, server
	}
	_, serverA := dial()
	clientB, serverB := dial()
	if serverA.server != serverB.server {
		t.Fatal("the two connections don't share the listener's owner")
	}

	// A wait keyed to A that never becomes ready, counting its retries.
	var retries atomic.Int64
	waitCtx, stopWait := context.WithCancel(ctx)
	waited := make(chan error, 1)
	go func() {
		waited <- serverA.server.WaitConn(waitCtx, serverA.raw, func(*transport.ServerEndpoint) (bool, error) {
			retries.Add(1)
			return false, nil
		})
	}()
	time.Sleep(100 * time.Millisecond)
	before := retries.Load()

	// 200 request/response exchanges on B.
	go func() {
		for {
			s, err := serverB.AcceptStream(ctx)
			if err != nil {
				return
			}
			go func() {
				b := make([]byte, 64)
				if _, err := io.ReadFull(s, b); err == nil {
					s.Write(b)
				}
				s.Close()
			}()
		}
	}()
	for range 200 {
		s, err := clientB.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write(make([]byte, 64)); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if b, err := io.ReadAll(s); err != nil || len(b) != 64 {
			t.Fatal(len(b), err)
		}
	}
	during := retries.Load() - before
	stopWait()
	if err := <-waited; err != context.Canceled {
		t.Fatalf("wait ended with %v, want context.Canceled", err)
	}
	t.Logf("A's wait reran %d times during 200 exchanges on B", during)
	if during > 10 {
		t.Fatalf("A's wait reran %d times during 200 exchanges on B, want at most 10", during)
	}
}

// shortHeaderRelay forwards between one client and a server, keeping a copy
// of the client's latest short-header packet.
type shortHeaderRelay struct {
	conn   *net.UDPConn
	server *net.UDPAddr
	mu     sync.Mutex
	client *net.UDPAddr
	last   []byte
}

func newShortHeaderRelay(t *testing.T, server string) *shortHeaderRelay {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := net.ResolveUDPAddr("udp", server)
	if err != nil {
		t.Fatal(err)
	}
	r := &shortHeaderRelay{conn: conn, server: addr}
	t.Cleanup(func() { conn.Close() })
	go func() {
		b := make([]byte, 65535)
		for {
			n, from, err := conn.ReadFromUDP(b)
			if err != nil {
				return
			}
			if from.Port == addr.Port && from.IP.Equal(addr.IP) {
				r.mu.Lock()
				client := r.client
				r.mu.Unlock()
				if client != nil {
					conn.WriteToUDP(b[:n], client)
				}
				continue
			}
			r.mu.Lock()
			r.client = from
			if b[0]&0x80 == 0 {
				r.last = append([]byte(nil), b[:n]...)
			}
			r.mu.Unlock()
			conn.WriteToUDP(b[:n], addr)
		}
	}()
	return r
}

// A datagram carrying a connection's ID that fails authentication changes
// nothing, so it wakes nobody: not that connection's waiters (the endpoint
// still routes it there) and not unkeyed ones.
func TestWaitIgnoresUnauthenticatedDatagrams(t *testing.T) {
	clientTLS, serverTLS := dialTLS(t)
	// Path MTU discovery is off, as in TestWaitIgnoresOtherConnections: its
	// probes are the connection's own activity, not the corrupt datagrams'.
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{DisablePathMTUDiscovery: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	relay := newShortHeaderRelay(t, l.Addr().String())
	client, err := DialAddr(ctx, relay.conn.LocalAddr().String(), clientTLS, &Config{DisablePathMTUDiscovery: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.CloseWithError(0, "") })
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s, err := client.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	ss, err := server.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(ss, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	relay.mu.Lock()
	sample := relay.last
	relay.mu.Unlock()
	if sample == nil {
		t.Fatal("relay saw no short-header packet")
	}

	var keyed, unkeyed atomic.Int64
	waitCtx, stopWait := context.WithCancel(ctx)
	done := make(chan struct{}, 2)
	go func() {
		server.server.WaitConn(waitCtx, server.raw, func(*transport.ServerEndpoint) (bool, error) {
			keyed.Add(1)
			return false, nil
		})
		done <- struct{}{}
	}()
	go func() {
		server.server.Wait(waitCtx, func(*transport.ServerEndpoint) (bool, error) {
			unkeyed.Add(1)
			return false, nil
		})
		done <- struct{}{}
	}()
	time.Sleep(100 * time.Millisecond)
	k0, u0 := keyed.Load(), unkeyed.Load()
	for i := range 200 {
		bad := append([]byte(nil), sample...)
		bad[len(bad)-1-i%16] ^= 0xff // corrupt the payload, keep the header
		if _, err := relay.conn.WriteToUDP(bad, relay.server); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(200 * time.Millisecond)
	dk, du := keyed.Load()-k0, unkeyed.Load()-u0
	stopWait()
	<-done
	<-done
	t.Logf("200 corrupt datagrams with the connection's ID: keyed wait reran %d times, unkeyed %d", dk, du)
	if dk > 2 || du > 2 {
		t.Fatalf("200 corrupt datagrams reran the keyed wait %d times and the unkeyed wait %d, want at most 2 each", dk, du)
	}
}
