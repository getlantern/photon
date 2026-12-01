package transport

import (
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// A lone socket on the unspecified address, as a dialer or a wildcard
// listener has, gets a network owner, so its connections send and receive
// on the path engine. Multipath, several wildcard sockets and new paths
// still need concrete local addresses.
func TestWildcardSocketGetsAnOwner(t *testing.T) {
	listen := func(t *testing.T) *net.UDPConn {
		socket, err := net.ListenUDP("udp", &net.UDPAddr{})
		if err != nil {
			t.Fatal(err)
		}
		return socket
	}
	peer := netip.MustParseAddrPort("127.0.0.1:443")

	t.Run("dialer", func(t *testing.T) {
		c, server := testPair(t, wire.Version1)
		drivePair(t, c, server, false, false)
		c.config.EnableMigration = true // as every public dial sets
		e, err := NewClientEndpoint(c, peer)
		if err != nil {
			t.Fatal(err)
		}
		// Prepared but not started, so the test can act as the owner.
		socket := listen(t)
		defer socket.Close()
		if _, err := buildPacketServer([]net.PacketConn{socket}, e, false); err != nil {
			t.Fatal(err)
		}
		owner := e.networks[c]
		if owner == nil {
			t.Fatal("no network owner for a wildcard socket")
		}
		if !owner.primary.local.Addr().IsUnspecified() || owner.primary.remote != peer {
			t.Fatal("primary tuple", owner.primary)
		}
		if err := owner.activate(time.Unix(100, 0)); err != nil || c.multipath == nil {
			t.Fatal("not on the path engine", err)
		}
		// A new path needs a concrete local address to tell it apart.
		if _, err := newPathTuple(owner.primary.local, peer); !errors.Is(err, errPathBinding) {
			t.Fatal("new path on the wildcard address", err)
		}
	})

	t.Run("multipath", func(t *testing.T) {
		c, _ := testPair(t, wire.Version1)
		c.config.EnableMigration = true
		c.config.multipathCapacity = 1
		e, err := NewClientEndpoint(c, peer)
		if err != nil {
			t.Fatal(err)
		}
		socket := listen(t)
		defer socket.Close()
		if s, err := NewUDPServer(socket, e); err == nil {
			s.Close()
			t.Fatal("multipath accepted a wildcard socket")
		}
	})

	t.Run("two wildcard sockets", func(t *testing.T) {
		e, err := NewClientOnlyEndpoint(8, 4)
		if err != nil {
			t.Fatal(err)
		}
		e.config.EnableMigration = true
		a, b := listen(t), listen(t)
		defer a.Close()
		defer b.Close()
		if s, err := NewUDPServerWithSockets([]*net.UDPConn{a, b}, e); err == nil {
			defer s.Close()
			if e.networks != nil {
				t.Fatal("bound owners on two wildcard sockets")
			}
		}
	})
}
