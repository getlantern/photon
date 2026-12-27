package transport

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// Failing over from a write never picks a path whose own socket is gone, and
// ends the connection when only such paths are left.
func TestWriteFailureSkipsDeadPaths(t *testing.T) {
	first := netip.MustParseAddrPort("192.0.2.1:443")
	second := netip.MustParseAddrPort("192.0.2.1:444")
	third := netip.MustParseAddrPort("192.0.2.1:445")
	other, wildcard := netip.MustParseAddrPort("192.0.2.9:443"), netip.MustParseAddrPort("0.0.0.0:443")
	peer := netip.MustParseAddrPort("192.0.2.2:443")
	peer2 := netip.MustParseAddrPort("192.0.2.3:443")
	for _, tc := range []struct {
		name  string
		paths [3]pathTuple
		live  []netip.AddrPort // sockets still registered
		cause error
		gone  [3]bool
		ends  bool
	}{
		{"shares the closed socket", [3]pathTuple{{first, peer}, {first, peer2}, {second, peer}}, []netip.AddrPort{first, second}, net.ErrClosed, [3]bool{true, true, false}, false},
		{"shares a socket still open", [3]pathTuple{{first, peer}, {first, peer2}, {second, peer}}, []netip.AddrPort{first, second}, syscall.ENETUNREACH, [3]bool{true, false, false}, false},
		{"another socket already gone", [3]pathTuple{{first, peer}, {second, peer}, {third, peer}}, []netip.AddrPort{first, third}, syscall.ENETUNREACH, [3]bool{true, true, false}, false},
		{"shares the closed wildcard socket", [3]pathTuple{{first, peer}, {other, peer}, {second, peer}}, []netip.AddrPort{wildcard, second}, net.ErrClosed, [3]bool{true, true, false}, false},
		{"closed, another socket already gone", [3]pathTuple{{first, peer}, {second, peer}, {third, peer}}, []netip.AddrPort{first, third}, net.ErrClosed, [3]bool{true, true, false}, false},
		{"no socket left", [3]pathTuple{{first, peer}, {second, peer}, {third, peer}}, []netip.AddrPort{first}, syscall.EPERM, [3]bool{}, true},
		{"no socket left, network gone", [3]pathTuple{{first, peer}, {second, peer}, {third, peer}}, []netip.AddrPort{first}, syscall.ENETUNREACH, [3]bool{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := sendingPathPair(t, wire.Version1)
			if _, err := c.multipath.issue(2); err != nil {
				t.Fatal(err)
			}
			if _, err := c.multipath.receiveNew(pathNew(2, 0, 0, "remote02")); err != nil {
				t.Fatal(err)
			}
			if _, err := c.multipath.application(2); err != nil {
				t.Fatal(err)
			}
			for id, tuple := range tc.paths {
				if err := c.bindPreparedPath(uint64(id), tuple.local, tuple.remote); err != nil {
					t.Fatal(err)
				}
			}
			e, err := NewClientEndpoint(c, peer)
			if err != nil {
				t.Fatal(err)
			}
			e.networks = map[*Conn]*networkOwner{c: {conn: c, primary: tc.paths[0], activationChecked: true}}
			e.locals = map[netip.AddrPort]bool{}
			for _, local := range tc.live {
				e.locals[local] = true
			}
			e.HandleWriteError(&Outbound{Conn: c, Local: first, Peer: peer, Data: make([]byte, 100)}, tc.cause, time.Unix(100, 0))
			if c.closed != tc.ends {
				t.Fatalf("closed %v, want %v", c.closed, tc.ends)
			}
			if tc.ends {
				return
			}
			for id, want := range tc.gone {
				if got := c.multipath.abandoned[uint64(id)] != nil; got != want {
					t.Errorf("path %d abandoned %v, want %v", id, got, want)
				}
			}
		})
	}
}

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

			if !errors.Is(cause, net.ErrClosed) {
				// So does another write that was under way on the path.
				e.HandleWriteError(&Outbound{Conn: c, Local: first, Peer: peer, Data: make([]byte, 100)}, cause, time.Unix(100, 0))
				if c.closed || c.multipath.abandoned[1] != nil {
					t.Fatal("a second write error on the abandoned path cost the surviving one")
				}
			}

			e.HandleWriteError(&Outbound{Conn: c, Local: second, Peer: peer, Data: make([]byte, 100)}, cause, time.Unix(101, 0))
			// Without another path, only a network that may return keeps it.
			if kept := errors.Is(cause, syscall.ENETUNREACH); c.closed == kept || (len(e.conns) != 0) != kept || kept && c.multipath.abandoned[1] != nil {
				t.Fatal("on the last path: closed", c.closed)
			}
		})
	}
}

// A closed socket takes a surviving path's probes on it along: their writes
// would fail next, and they belong to no path.
func TestWriteFailureDropsProbesOnClosedSocket(t *testing.T) {
	first := netip.MustParseAddrPort("192.0.2.1:443")
	second := netip.MustParseAddrPort("192.0.2.1:444")
	peer := netip.MustParseAddrPort("192.0.2.2:443")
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
	now := time.Unix(100, 0)
	selection, err := newMigrationSelection(pathTuple{second, peer})
	if err != nil {
		t.Fatal(err)
	}
	probe := func() *migrationCandidate {
		m, err := newUncreditedMigrationCandidate(pathTuple{first, peer}, now, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	selection.candidate = probe()
	selection.responders = []*migrationCandidate{probe()}
	c.multipath.paths[1].application.migration = selection
	e.HandleWriteError(&Outbound{Conn: c, Local: first, Peer: peer, Data: make([]byte, 100)}, net.ErrClosed, now)
	if c.closed || c.multipath.abandoned[1] != nil {
		t.Fatal("surviving path lost")
	}
	if selection.candidate != nil || len(selection.responders) != 0 || e.locals[first] {
		t.Fatal("probes stay on the closed socket")
	}
}

// A write that finds its socket closed by the endpoint's own shutdown isn't a
// failure of the connection: it ends as any other the endpoint closes.
func TestWriteFailureDuringShutdown(t *testing.T) {
	local, peer := netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.2:443")
	for _, stopping := range []bool{false, true} {
		c, _ := sendingPathPair(t, wire.Version1)
		for id := range uint64(2) {
			if err := c.bindPreparedPath(id, local, peer); err != nil {
				t.Fatal(err)
			}
		}
		e, err := NewClientEndpoint(c, peer)
		if err != nil {
			t.Fatal(err)
		}
		e.networks = map[*Conn]*networkOwner{c: {conn: c, primary: pathTuple{local, peer}, activationChecked: true}}
		e.locals = map[netip.AddrPort]bool{local: true}
		e.runtime = &UDPServer{stop: make(chan struct{})}
		if stopping {
			close(e.runtime.stop)
		}
		e.HandleWriteError(&Outbound{Conn: c, Local: local, Peer: peer, Data: make([]byte, 100)}, net.ErrClosed, time.Unix(100, 0))
		e.Close()
		want := net.ErrClosed
		if stopping {
			want = ErrEndpointClosed
		}
		if got := c.Ended(); !errors.Is(got, want) || errors.Is(got, ErrEndpointClosed) != stopping {
			t.Errorf("stopping %v: connection ended with %v, want %v", stopping, got, want)
		}
	}
}

// Nor does a write that shutdown interrupted on a borrowed socket cost a path,
// which could end the connection when there is no room to move its data.
func TestWriteDeadlineDuringShutdownKeepsPaths(t *testing.T) {
	first, second := netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.1:444")
	peer := netip.MustParseAddrPort("192.0.2.2:443")
	for _, stopping := range []bool{false, true} {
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
		e.runtime = &UDPServer{stop: make(chan struct{})}
		if stopping {
			close(e.runtime.stop)
		}
		e.HandleWriteError(&Outbound{Conn: c, Local: first, Peer: peer, Data: make([]byte, 100)}, os.ErrDeadlineExceeded, time.Unix(100, 0))
		if lost := c.multipath.abandoned[0] != nil; lost == stopping || c.closed {
			t.Errorf("stopping %v: path abandoned %v, connection closed %v", stopping, lost, c.closed)
		}
	}
}

// Nor is a read that shutdown interrupted, on a socket it closed or on a
// borrowed one, which it leaves open but gives a deadline.
func TestReadFailureDuringShutdown(t *testing.T) {
	local, peer := netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.2:443")
	for _, cause := range []error{net.ErrClosed, os.ErrDeadlineExceeded, syscall.ENETDOWN} {
		for _, stopping := range []bool{false, true} {
			c, _ := sendingPathPair(t, wire.Version1)
			for id := range uint64(2) {
				if err := c.bindPreparedPath(id, local, peer); err != nil {
					t.Fatal(err)
				}
			}
			e, err := NewClientEndpoint(c, peer)
			if err != nil {
				t.Fatal(err)
			}
			e.networks = map[*Conn]*networkOwner{c: {conn: c, primary: pathTuple{local, peer}, activationChecked: true}}
			e.locals = map[netip.AddrPort]bool{local: true}
			e.runtime = &UDPServer{stop: make(chan struct{})}
			if stopping {
				close(e.runtime.stop)
			}
			e.failLocalSocket(local, &net.OpError{Op: "read", Net: "udp", Err: cause})
			e.Close()
			ordinary := stopping && cause != syscall.ENETDOWN
			if got := c.Ended(); errors.Is(got, ErrEndpointClosed) != ordinary {
				t.Errorf("%v, stopping %v: connection ended with %v", cause, stopping, got)
			}
		}
	}
}

type closeCheckSocket struct {
	net.PacketConn
	onClose func()
}

func (s closeCheckSocket) Close() error { s.onClose(); return nil }

// Every shard stops before any of their sockets closes, since a shard may be
// writing on a socket another closes, and each shard closes its own only once.
func TestStopRuntimeStopsShardsBeforeClosingSockets(t *testing.T) {
	closes := 0
	group := []*UDPServer{{stop: make(chan struct{})}, {stop: make(chan struct{})}}
	socket := closeCheckSocket{onClose: func() {
		closes++
		for i, shard := range group {
			if !shard.stopping() {
				t.Errorf("close %d: shard %d not stopped yet", closes, i)
			}
		}
	}}
	shards := &serverShards{servers: group}
	for i, shard := range group {
		shard.shards = shards
		shard.sockets = map[netip.AddrPort]net.PacketConn{netip.AddrPortFrom(netip.IPv4Unspecified(), uint16(i+1)): socket}
	}
	group[1].stopRuntime()
	group[0].stopRuntime()
	if closes != len(group) {
		t.Errorf("sockets closed %d times, want %d", closes, len(group))
	}
}

// The same holds when several shards end at once: each caller stops every
// shard, or waits for whoever is stopping it, before it closes any socket.
func TestStopRuntimeConcurrentCallers(t *testing.T) {
	for range 500 {
		var group []*UDPServer
		var early atomic.Int32
		socket := closeCheckSocket{onClose: func() {
			for _, shard := range group {
				if !shard.stopping() {
					early.Add(1)
				}
			}
		}}
		for range 4 {
			group = append(group, &UDPServer{stop: make(chan struct{}), sockets: map[netip.AddrPort]net.PacketConn{{}: socket}})
		}
		shards := &serverShards{servers: group}
		for _, shard := range group {
			shard.shards = shards
		}
		var wg sync.WaitGroup
		for _, shard := range group {
			wg.Go(shard.stopRuntime)
		}
		wg.Wait()
		if early.Load() != 0 {
			t.Fatal("a socket closed before every shard stopped")
		}
	}
}
