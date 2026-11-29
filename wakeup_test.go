package quic

import (
	"context"
	"io"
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
	l, err := ListenAddr("127.0.0.1:0", serverTLS, nil)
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
		c, err := DialAddr(ctx, l.Addr().String(), clientTLS, nil)
		if err != nil {
			t.Fatal(err)
		}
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
