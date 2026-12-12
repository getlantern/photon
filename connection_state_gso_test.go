package quic

import (
	"context"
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
