package transport

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"
)

func addressAwareServer(t *testing.T, ctx context.Context) *UDPServer {
	t.Helper()
	server := testUDPServer(t)
	address := server.socket.LocalAddr().(*net.UDPAddr).AddrPort()
	if err := server.Do(ctx, func(e *ServerEndpoint) error { return e.bindNetworkOwner(address) }); err != nil {
		t.Fatal(err)
	}
	return server
}

// The system can hand a new socket the port of one already retired, whose
// address stays taken. Port zero then gets another; a port asked for is refused.
func TestOpenSocketSkipsRetiredPorts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server := addressAwareServer(t, ctx)
	any := netip.MustParseAddrPort("127.0.0.1:0")
	_, retired, err := server.openSocket(ctx, any, openedSocket{})
	if err != nil {
		t.Fatal(err)
	}
	if err := server.removeSocket(ctx, retired); err != nil {
		t.Fatal(err)
	}

	defer func(listen func(string, *net.UDPAddr) (*net.UDPConn, error)) { listenUDP = listen }(listenUDP)
	var first *net.UDPConn
	calls := 0
	listenUDP = func(network string, local *net.UDPAddr) (*net.UDPConn, error) {
		if calls++; calls == 1 {
			var err error
			first, err = net.ListenUDP(network, net.UDPAddrFromAddrPort(retired))
			return first, err
		}
		return net.ListenUDP(network, local)
	}
	_, address, err := server.openSocket(ctx, any, openedSocket{})
	if err != nil || address == retired || calls != 2 {
		t.Fatal(address, calls, err)
	}
	if _, err := first.WriteToUDPAddrPort([]byte{0}, address); !errors.Is(err, net.ErrClosed) {
		t.Fatal("refused socket left open:", err)
	}
	if _, _, err := server.openSocket(ctx, retired, openedSocket{}); !errors.Is(err, errDuplicateSocket) || calls != 3 {
		t.Fatal("reused an address asked for:", calls, err)
	}
}

// The limit is on sockets open at once, so a connection that keeps moving
// doesn't run out.
func TestSocketLimitCountsOpenSockets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	server := addressAwareServer(t, ctx)
	any := netip.MustParseAddrPort("127.0.0.1:0")
	for n := range 2 * maxSockets {
		_, address, err := server.openSocket(ctx, any, openedSocket{})
		if err != nil {
			t.Fatal("socket", n, err)
		}
		if err := server.removeSocket(ctx, address); err != nil {
			t.Fatal(err)
		}
	}
	for range maxSockets - 1 { // the first is the server's own
		if _, _, err := server.openSocket(ctx, any, openedSocket{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := server.openSocket(ctx, any, openedSocket{}); err == nil {
		t.Fatal("more open sockets than the limit")
	}
}

// A socket whose reader fails is closed, not left open until the runtime is:
// it no longer counts towards the limit.
func TestFailedReaderClosesSocket(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server := addressAwareServer(t, ctx)
	socket, address, err := server.openSocket(ctx, netip.MustParseAddrPort("127.0.0.1:0"), openedSocket{})
	if err != nil {
		t.Fatal(err)
	}
	if err := socket.SetReadDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := server.Wait(ctx, func(e *ServerEndpoint) (bool, error) { return !e.locals[address], nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := socket.WriteToUDPAddrPort([]byte{0}, address); !errors.Is(err, net.ErrClosed) {
		t.Fatal("left open:", err)
	}
}

// A retired socket's writer goes once it has exited and its results are
// settled, and not before.
func TestRetiredWritersAreDropped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	server := addressAwareServer(t, ctx)
	any := netip.MustParseAddrPort("127.0.0.1:0")
	open := func() (*net.UDPConn, netip.AddrPort) {
		t.Helper()
		socket, address, err := server.openSocket(ctx, any, openedSocket{})
		if err != nil {
			t.Fatal(err)
		}
		return socket, address
	}
	count := func() (n int) {
		t.Helper()
		if err := server.Do(ctx, func(*ServerEndpoint) error { n = len(server.writers); return nil }); err != nil {
			t.Fatal(err)
		}
		return n
	}
	socket, address := open()
	var w *socketWriter
	if err := server.Do(ctx, func(*ServerEndpoint) error {
		w = server.writerFor(socket)
		w.mu.Lock()
		w.completions = append(w.completions, writeCompletion{}) // not settled yet
		w.mu.Unlock()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := server.removeSocket(ctx, address); err != nil {
		t.Fatal(err)
	}
	if open(); count() != 1 {
		t.Fatal("dropped a writer with a result to settle")
	}
	w.mu.Lock()
	w.completions, w.running = nil, true
	w.mu.Unlock()
	if open(); count() != 1 {
		t.Fatal("dropped a writer still running")
	}
	w.mu.Lock()
	w.running = false
	w.mu.Unlock()
	last, _ := open()
	if count() != 0 {
		t.Fatal("kept a finished writer")
	}
	if err := server.Do(ctx, func(*ServerEndpoint) error { server.writerFor(last); return nil }); err != nil {
		t.Fatal(err)
	}
	if open(); count() != 1 {
		t.Fatal("dropped an open socket's writer")
	}
}
