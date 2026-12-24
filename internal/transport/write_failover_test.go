package transport

import (
	"net"
	"net/netip"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// A write can be the first to find a path gone: its socket closed before the
// reader's error is handled, or its network unreachable, which the reader
// never reports. That costs the path, not a connection with another.
func TestWriteFailureFailsOver(t *testing.T) {
	first := netip.MustParseAddrPort("192.0.2.1:443")
	second := netip.MustParseAddrPort("192.0.2.1:444")
	peer := netip.MustParseAddrPort("192.0.2.2:443")
	for _, cause := range []error{net.ErrClosed, syscall.ENETUNREACH, syscall.EMSGSIZE} {
		t.Run(cause.Error(), func(t *testing.T) {
			c, _ := sendingPathPair(t, wire.Version1)
			for id, local := range []netip.AddrPort{first, second} {
				if err := c.bindPreparedPath(uint64(id), local, peer); err != nil {
					t.Fatal(err)
				}
			}
			e, err := NewClientEndpoint(c, peer)
			if err != nil {
				t.Fatal(err)
			}
			e.networks = map[*Conn]*networkOwner{c: {conn: c, primary: pathTuple{first, peer}, activationChecked: true}}
			e.locals = map[netip.AddrPort]bool{first: true, second: true}
			if err := c.queueFrameOnPath(0, wire.PingFrame{}); err != nil {
				t.Fatal(err)
			}
			q := c.multipath.paths[0].application.space.queue
			item := q[len(q)-1]

			e.HandleWriteError(&Outbound{Conn: c, Local: first, Peer: peer, Data: make([]byte, 100)}, cause, time.Unix(100, 0))
			if c.closed || len(e.conns) != 1 {
				t.Fatal("connection with a usable path removed")
			}
			if c.multipath.abandoned[0] == nil || c.multipath.abandoned[1] != nil {
				t.Fatal("want path 0 alone abandoned")
			}
			if code := queuedAbandonCode(t, c, 0); code != wire.PathAbandonUnstable {
				t.Fatalf("abandoned with code %#x", code)
			}
			moved := 0
			for _, queued := range c.multipath.paths[1].application.space.queue {
				if queued == item {
					moved++
				}
			}
			if moved != 1 {
				t.Fatalf("queued frame moved %d times, want once", moved)
			}

			// The reader's own error follows, and changes nothing more.
			e.failLocalSocket(first, cause)
			if c.closed || c.multipath.abandoned[1] != nil {
				t.Fatal("reader's error after the write's cost the surviving path")
			}

			e.HandleWriteError(&Outbound{Conn: c, Local: second, Peer: peer, Data: make([]byte, 100)}, cause, time.Unix(101, 0))
			if !c.closed || len(e.conns) != 0 {
				t.Fatal("connection kept without a usable path")
			}
		})
	}
}
