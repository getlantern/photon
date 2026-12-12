package quic

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// awaitRemoteAddr waits for c's peer address to become want. Data from a
// rebound peer is delivered as it arrives, about a round trip before its
// new address is validated and the connection moves to it.
func awaitRemoteAddr(t *testing.T, c *Conn, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for c.RemoteAddr().String() != want {
		if time.Now().After(deadline) {
			t.Fatalf("remote %s, want %s", c.RemoteAddr(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

// A NAT rebinding mid-transfer loses nothing: the server records and
// acknowledges packets from the client's new address while it validates
// that address, so the client declares none of them lost. The relay drops
// nothing (see the window below), so any loss counted here is spurious. The
// server sends to the new address as soon as it sees it (RFC 9000 §9.3); any
// ACKs it sent the old mapping just before still arrive with that mapping
// kept, and with it gone, as is usual, they don't, and later ACKs cover
// those packets.
// PacketsLost is net of losses a late ACK recovers; TestUDPActorPortRebinding
// checks that none is declared at all.
func TestRebindingDeclaresNoLoss(t *testing.T) {
	for _, keepOld := range []bool{true, false} {
		t.Run(map[bool]string{true: "old-mapping-kept", false: "old-mapping-gone"}[keepOld], func(t *testing.T) {
			testRebindingDeclaresNoLoss(t, keepOld)
		})
	}
}

func testRebindingDeclaresNoLoss(t *testing.T, keepOld bool) {
	clientTLS, serverTLS := dialTLS(t)
	// The relay's sockets keep the default receive buffer, about 90 of these
	// datagrams on Linux, and a burst beyond it is dropped: real loss,
	// declared rightly, which this test would blame on the rebinding. A
	// 64 KiB window keeps the client's flight to about 50, still spanning
	// the rebinding.
	const window = 64 << 10
	listener, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{
		InitialStreamReceiveWindow: window, MaxStreamReceiveWindow: window,
		InitialConnectionReceiveWindow: window, MaxConnectionReceiveWindow: window,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: listener.Addr().(*net.UDPAddr).Port}
	open := func() *net.UDPConn {
		t.Helper()
		s, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	front, oldBack, newBack := open(), open(), open()
	var active atomic.Pointer[net.UDPConn]
	var clientAddress atomic.Pointer[net.UDPAddr]
	active.Store(oldBack)
	var workers sync.WaitGroup
	workers.Add(3)
	go func() {
		defer workers.Done()
		buffer := make([]byte, 65535)
		for {
			n, from, err := front.ReadFromUDP(buffer)
			if err != nil {
				return
			}
			clientAddress.Store(from)
			if _, err = active.Load().WriteToUDP(buffer[:n], target); err != nil {
				return
			}
		}
	}()
	for _, back := range []*net.UDPConn{oldBack, newBack} {
		go func() {
			defer workers.Done()
			buffer := make([]byte, 65535)
			for {
				n, _, err := back.ReadFromUDP(buffer)
				if err != nil {
					return
				}
				if back == oldBack && !keepOld && active.Load() == newBack {
					continue // the old mapping is gone
				}
				if addr := clientAddress.Load(); addr != nil {
					if _, err = front.WriteToUDP(buffer[:n], addr); err != nil {
						return
					}
				}
			}
		}()
	}
	defer func() { front.Close(); oldBack.Close(); newBack.Close(); workers.Wait() }()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, front.LocalAddr().String(), clientTLS, &Config{LocalAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const size = 2 << 20
	received := make(chan error, 1)
	go func() {
		receive, err := server.AcceptUniStream(ctx)
		if err != nil {
			received <- err
			return
		}
		n, err := io.Copy(io.Discard, receive)
		if err == nil && n != size {
			err = io.ErrUnexpectedEOF
		}
		received <- err
	}()
	send, err := client.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	chunk := make([]byte, 16<<10)
	for written := 0; written < size; written += len(chunk) {
		if written == size/4 {
			active.Store(newBack)
		}
		if _, err := send.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := send.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-received; err != nil {
		t.Fatal(err)
	}
	awaitRemoteAddr(t, server, newBack.LocalAddr().String())
	stats := client.ConnectionStats()
	t.Logf("client lost %d packets (%d bytes) of %d sent", stats.PacketsLost, stats.BytesLost, stats.PacketsSent)
	if stats.PacketsLost != 0 {
		t.Fatalf("client declared %d packets lost across the rebinding", stats.PacketsLost)
	}
}
