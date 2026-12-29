package quic

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"
)

// When one of a connection's two networks goes silent, reporting nothing, the
// other carries on with the transfer, resending what the silent one took. The
// silent one takes over in turn if it comes back and the other goes.
func TestSilentPathDoesNotStallTransfer(t *testing.T) {
	for _, upload := range []bool{false, true} {
		for _, silent := range []int{0, 1} {
			t.Run(fmt.Sprintf("upload=%v/path=%d", upload, silent), func(t *testing.T) {
				testSilentPath(t, upload, silent)
			})
		}
	}
}

func testSilentPath(t *testing.T, upload bool, silent int) {
	clientTLS, serverTLS := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{EnableMultipath: true})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	relay := newSilencingRelay(t, listener.Addr().String())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, err := DialAddr(ctx, relay.conn.LocalAddr().String(), clientTLS, &Config{EnableMultipath: true, LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.OpenPath(ctx, 1, bind, relay.conn.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	locals := []net.Addr{client.LocalAddr(), second.LocalAddr()}

	from, to := server, client
	if upload {
		from, to = client, server
	}
	send, err := from.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		chunk := make([]byte, 20000)
		for {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
			if _, err := send.Write(chunk); err != nil {
				return
			}
		}
	}()
	receive, err := to.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := receive.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.CopyN(io.Discard, receive, 1<<20); err != nil {
		t.Fatal(err)
	}
	relay.mu.Lock()
	relay.dead = netip.MustParseAddrPort(locals[silent].String())
	relay.mu.Unlock()
	began := time.Now()
	if err := receive.SetReadDeadline(began.Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := io.CopyN(io.Discard, receive, 4<<20); err != nil {
		t.Fatalf("stalled %v after the path went silent, with %d bytes read: %v", time.Since(began), n, err)
	}

	// Then the other goes too, and only the first comes back.
	relay.mu.Lock()
	relay.all = true
	relay.mu.Unlock()
	time.Sleep(time.Second)
	relay.mu.Lock()
	relay.all, relay.dead = false, netip.MustParseAddrPort(locals[1-silent].String())
	relay.mu.Unlock()
	began = time.Now()
	if err := receive.SetReadDeadline(began.Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := io.CopyN(io.Discard, receive, 16<<20); err != nil {
		t.Fatalf("stalled %v after the first path came back, with %d bytes read: %v", time.Since(began), n, err)
	}
}
