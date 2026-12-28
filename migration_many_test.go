package quic

import (
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// Each move to another local address opens a socket and closes the last. A
// connection can move far more often than the sockets it may have open at once.
func TestManyMigrations(t *testing.T) {
	clientTLS, serverTLS := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", serverTLS, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, err := DialAddr(ctx, listener.Addr().String(), clientTLS, &Config{LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for n := range 80 {
		if err := client.Migrate(ctx, bind); err != nil {
			t.Fatal("move", n, err)
		}
	}
	send, err := client.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := send.Write([]byte("still here")); err != nil {
		t.Fatal(err)
	}
	if err := send.Close(); err != nil {
		t.Fatal(err)
	}
	receive, err := server.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := io.ReadAll(receive); err != nil || string(data) != "still here" {
		t.Fatalf("data=%q err=%v", data, err)
	}
}
