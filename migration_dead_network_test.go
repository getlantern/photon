package quic

import (
	"context"
	"io"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"
)

// silencingRelay forwards datagrams between clients and server, each client
// address through a socket of its own, until silence names an address: then
// it drops everything from and to that one, as a network that died does.
type silencingRelay struct {
	conn   *net.UDPConn
	server netip.AddrPort
	mu     sync.Mutex
	dead   netip.AddrPort
	out    map[netip.AddrPort]*net.UDPConn
}

func newSilencingRelay(t *testing.T, server string) *silencingRelay {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	r := &silencingRelay{conn: conn, server: netip.MustParseAddrPort(server), out: map[netip.AddrPort]*net.UDPConn{}}
	var wg sync.WaitGroup
	wg.Go(func() {
		buf := make([]byte, 65536)
		for {
			n, from, err := conn.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			r.mu.Lock()
			out, dead := r.out[from], from == r.dead
			if out == nil && !dead {
				if out, err = net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}); err == nil {
					r.out[from] = out
					wg.Go(func() { r.back(out, from) })
				}
			}
			r.mu.Unlock()
			if !dead && out != nil {
				out.WriteToUDPAddrPort(buf[:n], r.server)
			}
		}
	})
	t.Cleanup(func() {
		conn.Close()
		r.mu.Lock()
		for _, out := range r.out {
			out.Close()
		}
		r.mu.Unlock()
		wg.Wait()
	})
	return r
}

func (r *silencingRelay) back(out *net.UDPConn, client netip.AddrPort) {
	buf := make([]byte, 65536)
	for {
		n, _, err := out.ReadFromUDPAddrPort(buf)
		if err != nil {
			return
		}
		r.mu.Lock()
		dead := client == r.dead
		r.mu.Unlock()
		if !dead {
			r.conn.WriteToUDPAddrPort(buf[:n], client)
		}
	}
}

func (r *silencingRelay) silence(client netip.AddrPort) {
	r.mu.Lock()
	r.dead = client
	r.mu.Unlock()
}

// A client whose network dies in the middle of an upload has a full window of
// packets nobody will acknowledge. Migrating to another address must work
// all the same: that is when it matters most.
func TestMigrateFromDeadNetwork(t *testing.T) {
	for _, mp := range []bool{false, true} {
		name := "single path"
		if mp {
			name = "multipath"
		}
		t.Run(name, func(t *testing.T) {
			ct, st := dialTLS(t)
			listener, err := ListenAddr("127.0.0.1:0", st, &Config{EnableMultipath: mp})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			relay := newSilencingRelay(t, listener.Addr().String())
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			client, err := DialAddr(ctx, relay.conn.LocalAddr().String(), ct, &Config{EnableMultipath: mp, LocalAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}})
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseWithError(0, "")
			server, err := listener.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			stream, err := client.OpenStreamSync(ctx)
			if err != nil {
				t.Fatal(err)
			}
			const size = 64 << 20
			sent := make(chan error, 1)
			go func() {
				_, err := stream.Write(make([]byte, size))
				if err == nil {
					err = stream.Close()
				}
				sent <- err
			}()
			received, err := server.AcceptStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.CopyN(io.Discard, received, 4<<20); err != nil {
				t.Fatal(err)
			}
			relay.silence(netip.MustParseAddrPort(client.LocalAddr().String()))
			rest := make(chan error, 1)
			go func() {
				n, err := io.Copy(io.Discard, received)
				if err == nil && n != size-4<<20 {
					err = io.ErrUnexpectedEOF
				}
				rest <- err
			}()
			// Long enough to fill the window.
			time.Sleep(300 * time.Millisecond)
			start := time.Now()
			if err := client.Migrate(ctx, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}); err != nil {
				t.Fatal("migrating off the dead network after ", time.Since(start), ": ", err)
			}
			t.Log("migrated in", time.Since(start))
			for _, done := range []chan error{sent, rest} {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
