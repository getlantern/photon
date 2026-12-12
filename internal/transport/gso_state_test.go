package transport

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

func TestSegmentingSocketReportsProbeAndFallback(t *testing.T) {
	s := testUDPServer(t)
	segments := func() (on, still bool) {
		t.Helper()
		if err := s.Do(context.Background(), func(*ServerEndpoint) error {
			var socket = s.socket
			got, ok := s.SegmentingSocket(netip.AddrPort{})
			if ok && got != socket {
				t.Errorf("SegmentingSocket returned %p, want the server's socket %p", got, socket)
			}
			on, still = ok, s.StillSegmenting(got)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return on, still
	}
	want := !gsoDisabled && gsoSupported(s.socket)
	if on, still := segments(); on != want || still != want {
		t.Fatalf("before a fallback: SegmentingSocket on=%v, StillSegmenting=%v, want both %v", on, still, want)
	}
	if s.StillSegmenting(nil) {
		t.Fatal("StillSegmenting(nil) = true")
	}
	if err := s.Do(context.Background(), func(*ServerEndpoint) error {
		s.stopSegmenting(s.socket)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if on, _ := segments(); on {
		t.Fatal("SegmentingSocket still reports GSO after the kernel rejected a segmented send")
	}
	if s.StillSegmenting(s.socket) {
		t.Fatal("StillSegmenting reports GSO after the kernel rejected a segmented send")
	}
}

// Shards share their sockets, so a rejected segmented send on one shard
// shows on every shard's StillSegmenting.
func TestShardsShareSegmentationFailures(t *testing.T) {
	_, unused := testPair(t, wire.Version1)
	codec, _ := token.NewRetryTokens([32]byte{5}, nil, time.Minute)
	socket, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewShardedUDPServer(socket, Config{Version: wire.Version1, TLS: unused.config.TLS, Parameters: wire.DefaultTransportParameters()}, codec, 4, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	shards := s.group()
	if !shards[0].StillSegmenting(socket) {
		t.Fatal("StillSegmenting false before any failure")
	}
	if err := shards[2].Do(context.Background(), func(*ServerEndpoint) error {
		shards[2].stopSegmenting(socket)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i, shard := range shards {
		if shard.StillSegmenting(socket) {
			t.Errorf("shard %d: StillSegmenting true after shard 2's send was rejected", i)
		}
		var selected *net.UDPConn
		if err := shard.Do(context.Background(), func(*ServerEndpoint) error {
			selected, _ = shard.SegmentingSocket(netip.AddrPort{})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if selected != nil {
			t.Errorf("shard %d: SegmentingSocket still selects the socket after shard 2's send was rejected", i)
		}
	}
}
