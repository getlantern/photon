package quic

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
	"github.com/getlantern/photon/internal/wire"
)

// holdConfirmation relays between one client and remote. Until release, it
// keeps back every server datagram holding a 1-RTT packet, so the client's
// handshake completes but can't be confirmed.
func holdConfirmation(t *testing.T, remote *net.UDPAddr) (addr *net.UDPAddr, release func()) {
	t.Helper()
	front, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	back, err := net.DialUDP("udp4", nil, remote)
	if err != nil {
		front.Close()
		t.Fatal(err)
	}
	var (
		mu     sync.Mutex
		client *net.UDPAddr
		held   [][]byte
		open   bool
		done   sync.WaitGroup
	)
	done.Go(func() {
		buffer := make([]byte, 65535)
		for {
			n, from, err := front.ReadFromUDP(buffer)
			if err != nil {
				return
			}
			mu.Lock()
			client = from
			mu.Unlock()
			_, _ = back.Write(buffer[:n])
		}
	})
	done.Go(func() {
		buffer := make([]byte, 65535)
		for {
			n, err := back.Read(buffer)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return
				}
				continue
			}
			mu.Lock()
			if !open && hasShortHeader(buffer[:n]) {
				held = append(held, append([]byte(nil), buffer[:n]...))
			} else {
				_, _ = front.WriteToUDP(buffer[:n], client)
			}
			mu.Unlock()
		}
	})
	t.Cleanup(func() { front.Close(); back.Close(); done.Wait() })
	return front.LocalAddr().(*net.UDPAddr), func() {
		mu.Lock()
		defer mu.Unlock()
		open = true
		for _, datagram := range held {
			_, _ = front.WriteToUDP(datagram, client)
		}
		held = nil
	}
}

func hasShortHeader(datagram []byte) bool {
	for len(datagram) > 0 {
		if datagram[0]&0x80 == 0 {
			return datagram[0]&0x40 != 0
		}
		h, err := wire.ParseHeader(datagram, 0)
		if err != nil || h.PacketLen <= 0 || h.PacketLen > len(datagram) {
			return false
		}
		datagram = datagram[h.PacketLen:]
	}
	return false
}

func TestDialReturnsBeforeConfirmation(t *testing.T) {
	for _, multipath := range []bool{false, true} {
		name := "ordinary"
		if multipath {
			name = "multipath"
		}
		t.Run(name, func(t *testing.T) {
			clientTLS, serverTLS := dialTLS(t)
			listener, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{EnableMultipath: multipath})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			relay, release := holdConfirmation(t, listener.Addr().(*net.UDPAddr))
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cfg := &Config{EnableMultipath: multipath, LocalAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}}
			if multipath {
				short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
				defer stop()
				if c, err := DialAddr(short, relay.String(), clientTLS, cfg); !errors.Is(err, context.DeadlineExceeded) {
					if err == nil {
						c.CloseWithError(0, "")
					}
					t.Fatalf("multipath dial without confirmation: %v", err)
				}
				return
			}
			client, err := DialAddr(ctx, relay.String(), clientTLS, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseWithError(0, "")

			// Data reaches the server while the client is unconfirmed.
			stream, err := client.OpenStreamSync(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := stream.Write([]byte("early")); err != nil {
				t.Fatal(err)
			}
			if err := stream.Close(); err != nil {
				t.Fatal(err)
			}
			server, err := listener.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			peer, err := server.AcceptStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := io.ReadAll(peer); err != nil || string(got) != "early" {
				t.Fatalf("read %q, %v", got, err)
			}

			// Path calls wait for confirmation instead of failing. That AddPath is
			// waiting, not yet to run, is checked in internal/transport.
			short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
			defer stop()
			if err := client.Migrate(short, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("unconfirmed migration: %v", err)
			}
			socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer socket.Close()
			source := &Transport{Conn: socket}
			defer source.Close()
			added := make(chan error, 1)
			go func() {
				_, err := client.AddPath(source)
				added <- err
			}()
			select {
			case err := <-added:
				t.Fatalf("AddPath returned before confirmation: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			release()
			select {
			case err := <-added:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("AddPath didn't return after confirmation")
			}
		})
	}
}

// A wildcard dial knows its concrete address from the server's first reply, so
// LocalAddr must not report the wildcard one until confirmation.
func TestDialLocalAddrBeforeConfirmation(t *testing.T) {
	if !transport.SupportsPacketInfo {
		t.Skip("needs packet info")
	}
	clientTLS, serverTLS := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", serverTLS, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	relay, release := holdConfirmation(t, listener.Addr().(*net.UDPAddr))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, relay.String(), clientTLS, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	before := client.LocalAddr().(*net.UDPAddr)
	if _, _, ok := client.PathAddresses(0); ok || !before.IP.Equal(net.IPv4(127, 0, 0, 1)) {
		t.Fatalf("unconfirmed: path 0 published %v, local address %v", ok, before)
	}
	release()
	for {
		if _, _, ok := client.PathAddresses(0); ok {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("not confirmed after release")
		}
		time.Sleep(time.Millisecond)
	}
	if after := client.LocalAddr(); after.String() != before.String() {
		t.Fatalf("local address changed from %v to %v", before, after)
	}
}
