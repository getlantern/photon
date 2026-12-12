package quic

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestConnectionStateGSO(t *testing.T) {
	want := kernelSegments(t)
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.server.Close()
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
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
		// Without the socket it was found on, the state can't claim GSO.
		c.conn.gsoSocket.Store(nil)
		if c.conn.ConnectionState().GSO {
			t.Errorf("%s: ConnectionState().GSO stays true without the segmenting socket", c.name)
		}
	}
}

func TestConnectionStateGSOFollowsMigration(t *testing.T) {
	want := kernelSegments(t)
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.server.Close()
	if _, err := l.Accept(ctx); err != nil {
		t.Fatal(err)
	}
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
