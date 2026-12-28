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
	_, retired, err := server.openSocket(ctx, any)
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
	_, address, err := server.openSocket(ctx, any)
	if err != nil || address == retired || calls != 2 {
		t.Fatal(address, calls, err)
	}
	if _, err := first.WriteToUDPAddrPort([]byte{0}, address); !errors.Is(err, net.ErrClosed) {
		t.Fatal("refused socket left open:", err)
	}
	if _, _, err := server.openSocket(ctx, retired); !errors.Is(err, errDuplicateSocket) || calls != 3 {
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
		_, address, err := server.openSocket(ctx, any)
		if err != nil {
			t.Fatal("socket", n, err)
		}
		if err := server.removeSocket(ctx, address); err != nil {
			t.Fatal(err)
		}
	}
	for range maxSockets - 1 { // the first is the server's own
		if _, _, err := server.openSocket(ctx, any); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := server.openSocket(ctx, any); err == nil {
		t.Fatal("more open sockets than the limit")
	}
}
