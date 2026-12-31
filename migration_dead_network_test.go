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
	all    bool // every address is dead
	missed bool // something from dead was dropped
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
	forwarded := make(chan struct{})
	go func() {
		defer close(forwarded)
		buf := make([]byte, 65536)
		for {
			n, from, err := conn.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			r.mu.Lock()
			out, dead := r.out[from], r.all || from == r.dead
			r.missed = r.missed || from == r.dead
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
	}()
	t.Cleanup(func() {
		conn.Close()
		<-forwarded // it opens the sockets closed next
		for _, out := range r.out {
			out.Close()
		}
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
		dead := r.all || client == r.dead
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

// A client's network can die with a full window of packets on it that nobody
// will acknowledge, the client's own in an upload, the server's in a download.
// Moving to another address must work all the same: that is when it matters
// most.
func TestMoveFromDeadNetwork(t *testing.T) {
	for _, tc := range []struct {
		name             string
		mp, down, staged bool
	}{
		{name: "upload"},
		{name: "upload, multipath", mp: true},
		{name: "upload, AddPath", staged: true},
		{name: "download", down: true},
		{name: "download, AddPath", down: true, staged: true},
	} {
		t.Run(tc.name, func(t *testing.T) { testMoveFromDeadNetwork(t, tc.mp, tc.down, tc.staged) })
	}
}

func testMoveFromDeadNetwork(t *testing.T, mp, down, staged bool) {
	const size, before = 64 << 20, 4 << 20
	ct, st := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", st, &Config{EnableMultipath: mp})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	relay := newSilencingRelay(t, listener.Addr().String())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := migrationTransport(t).Dial(ctx, relay.conn.LocalAddr(), ct, &Config{EnableMultipath: mp})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	from, to := client, server
	if down {
		from, to = server, client
	}
	stream, err := from.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sent := make(chan error, 1)
	go func() {
		_, err := stream.Write(make([]byte, size))
		if err == nil {
			err = stream.Close()
		}
		sent <- err
	}()
	received, err := to.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.CopyN(io.Discard, received, before); err != nil {
		t.Fatal(err)
	}
	relay.silence(netip.MustParseAddrPort(client.LocalAddr().String()))
	rest := make(chan error, 1)
	go func() {
		n, err := io.Copy(io.Discard, received)
		if err == nil && n != size-before {
			err = io.ErrUnexpectedEOF
		}
		rest <- err
	}()
	// Long enough to fill the window.
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	if staged {
		var path *Path
		if path, err = client.AddPath(migrationTransport(t)); err == nil {
			if err = path.Probe(ctx); err == nil {
				err = path.Switch()
			}
		}
	} else {
		err = client.Migrate(ctx, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	}
	if err != nil {
		t.Fatal("moving off the dead network, after ", time.Since(start), ": ", err)
	}
	t.Log("moved in", time.Since(start))
	for _, done := range []chan error{sent, rest} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
