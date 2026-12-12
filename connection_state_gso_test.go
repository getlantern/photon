package quic

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

// gsoPair dials a connection to a new listener with cfg on both sides.
func gsoPair(t *testing.T, ctx context.Context, cfg *Config) (client, server *Conn) {
	t.Helper()
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	client, err = DialAddr(ctx, l.Addr().String(), clientTLS, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.server.Close() })
	server, err = l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

func TestConnectionStateGSO(t *testing.T) {
	want := kernelSegments(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, server := gsoPair(t, ctx, &Config{})
	for _, c := range []struct {
		name string
		conn *Conn
	}{{"client", client}, {"server", server}} {
		if got := c.conn.ConnectionState().GSO; got != want {
			t.Errorf("%s: ConnectionState().GSO = %v, want %v (the kernel's UDP_SEGMENT support)", c.name, got, want)
		}
		if !want {
			continue
		}
		// Without the socket it was found on, the state can't claim GSO. On
		// the owner, so a late path-0 publication can't restore it first.
		var got bool
		if err := c.conn.server.DoConn(ctx, c.conn.raw, func(*transport.ServerEndpoint) error {
			c.conn.gsoSocket.Store(nil)
			got = c.conn.ConnectionState().GSO
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if got {
			t.Errorf("%s: ConnectionState().GSO stays true without the segmenting socket", c.name)
		}
	}
}

func TestConnectionStateGSOOffWithMultipath(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, server := gsoPair(t, ctx, &Config{EnableMultipath: true})
	for _, c := range []struct {
		name string
		conn *Conn
	}{{"client", client}, {"server", server}} {
		for !c.conn.ConnectionState().SupportsMultipath {
			if ctx.Err() != nil {
				t.Fatalf("%s: multipath not negotiated", c.name)
			}
			time.Sleep(time.Millisecond)
		}
		if c.conn.ConnectionState().GSO {
			t.Errorf("%s: ConnectionState().GSO = true on a multipath connection, whose packets aren't segmented", c.name)
		}
	}
}

func TestConnectionStateGSOFollowsMigration(t *testing.T) {
	want := kernelSegments(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, _ := gsoPair(t, ctx, &Config{})
	before := client.gsoSocket.Load()
	if err := client.Migrate(ctx, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}); err != nil {
		t.Fatal(err)
	}
	after := client.gsoSocket.Load()
	if got := client.ConnectionState().GSO; got != want {
		t.Fatalf("after Migrate: ConnectionState().GSO = %v, want %v", got, want)
	}
	if want && (after == nil || after == before) {
		t.Fatalf("after Migrate: GSO socket %p, want the new socket, not %p", after, before)
	}
	local, _, _ := client.raw.CurrentPathAddresses(0)
	if want && local != after.LocalAddr().(*net.UDPAddr).AddrPort() {
		t.Fatalf("GSO socket is %v, path 0 sends from %v", after.LocalAddr(), local)
	}
}
