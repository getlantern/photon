package quic

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestPublicPathContext(t *testing.T) {
	clientTLS, serverTLS := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{EnableMultipath: true})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bind := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, err := DialAddr(ctx, listener.Addr().String(), clientTLS, &Config{EnableMultipath: true, LocalAddr: bind})
	if err != nil {
		t.Fatal(err)
	}
	defer client.server.Close()
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	open := func(id uint64) (*Path, context.Context) {
		t.Helper()
		path, err := client.OpenPath(ctx, id, bind, listener.Addr().(*net.UDPAddr))
		if err != nil {
			t.Fatal(err)
		}
		if path.Context().Err() != nil {
			t.Fatal("ended at once")
		}
		remote, ok := server.PathContext(id)
		if !ok || remote.Err() != nil {
			t.Fatal("the server's has ended", ok)
		}
		return path, remote
	}
	cause := func(path context.Context) error {
		t.Helper()
		select {
		case <-path.Done():
		case <-ctx.Done():
			t.Fatal("path didn't end")
		}
		return context.Cause(path)
	}
	var abandoned *PathAbandonedError

	path, remote := open(1)
	if err := path.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cause(path.Context()); err != ErrPathClosed {
		t.Fatal("closed here:", err)
	}
	if err := cause(remote); !errors.As(err, &abandoned) || !abandoned.Remote || abandoned.ErrorCode != 0x3e {
		t.Fatal("closed by the client:", err)
	}

	path, _ = open(2)
	if err := server.AbandonPath(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err := cause(path.Context()); !errors.As(err, &abandoned) || !abandoned.Remote {
		t.Fatal("closed by the server:", err)
	}

	path, _ = open(3)
	first, ok := client.PathContext(0)
	if !ok || first.Err() != nil {
		t.Fatal("the first path has ended", ok)
	}
	if err := client.AbandonPath(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if err := cause(first); err != ErrPathClosed {
		t.Fatal("first path:", err)
	}
	if err := client.CloseWithError(7, "bye"); err != nil {
		t.Fatal(err)
	}
	var application *ApplicationError
	if err := cause(path.Context()); !errors.As(err, &application) || application.ErrorCode != 7 {
		t.Fatal("connection closed:", err)
	}
	if _, ok := client.PathContext(9); ok {
		t.Fatal("a context for a path never opened")
	}
}
