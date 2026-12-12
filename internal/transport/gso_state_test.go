package transport

import (
	"context"
	"net/netip"
	"testing"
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
