package transport

import (
	"net"
	"testing"
	"time"
)

// A connection's received-packet history holds no range storage until a
// packet arrives, then only what its ranges need.
func TestReceivedRangesGrowOnDemand(t *testing.T) {
	r, err := NewReceived(128)
	if err != nil {
		t.Fatal(err)
	}
	if cap(r.ranges) != 0 {
		t.Fatal("ranges preallocated", cap(r.ranges))
	}
	now := time.Now()
	for _, pn := range []uint64{0, 1, 3} {
		if _, err := r.record(pn, now); err != nil {
			t.Fatal(err)
		}
	}
	if len(r.ranges) != 2 || cap(r.ranges) >= 128 {
		t.Fatal("ranges", len(r.ranges), cap(r.ranges))
	}
}

// A dialed connection's own socket takes a short packet queue; one serving a
// listener keeps the long one, as does a borrowed socket (Transport), which
// can gain a listener later.
func TestClientOnlySocketQueueDepth(t *testing.T) {
	if got := testUDPServer(t).packets.capacity(); got != 1024 {
		t.Fatal("listener queue", got)
	}
	endpoint, err := NewClientOnlyEndpoint(8, 4)
	if err != nil {
		t.Fatal(err)
	}
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewUDPServer(socket, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	if got := server.packets.capacity(); got != 256 {
		t.Fatal("client-only queue", got)
	}
	lent, err := NewClientOnlyEndpoint(8, 4)
	if err != nil {
		t.Fatal(err)
	}
	socket2, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer socket2.Close()
	borrowed, err := NewPacketServerBorrowed(socket2, lent)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { borrowed.Close() })
	if got := borrowed.packets.capacity(); got != 1024 {
		t.Fatal("borrowed socket's queue", got)
	}
}
