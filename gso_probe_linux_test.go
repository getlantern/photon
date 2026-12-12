package quic

import (
	"net"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

// kernelSegments probes UDP_SEGMENT on a fresh socket, independently of the
// transport's own probe.
func kernelSegments(t *testing.T) bool {
	t.Helper()
	if os.Getenv("PHOTON_DISABLE_GSO") != "" {
		return false
	}
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	raw, err := socket.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var probeErr error
	if err := raw.Control(func(fd uintptr) {
		_, probeErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_UDP, unix.UDP_SEGMENT)
	}); err != nil {
		t.Fatal(err)
	}
	return probeErr == nil
}
