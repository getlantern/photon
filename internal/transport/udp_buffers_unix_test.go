//go:build linux || darwin

package transport

import (
	"net"
	"testing"

	"golang.org/x/sys/unix"
)

func receiveBuffer(t *testing.T, c *net.UDPConn) int {
	t.Helper()
	raw, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var size int
	var serr error
	if err := raw.Control(func(fd uintptr) { size, serr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF) }); err != nil || serr != nil {
		t.Fatal(err, serr)
	}
	return grantedBuffer(size)
}

// configureSocketBuffers raises a small buffer and never lowers one a
// caller set larger than socketBufferSize.
func TestConfigureSocketBuffersRaisesButNeverLowers(t *testing.T) {
	small, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer small.Close()
	_ = small.SetReadBuffer(16 << 10)
	before := receiveBuffer(t, small)
	configureSocketBuffers(small)
	after := receiveBuffer(t, small)
	if after < before {
		t.Fatal("receive buffer lowered:", before, "to", after)
	}
	// Raising is best effort: a kernel may refuse the size outright, as
	// Darwin does above kern.ipc.maxsockbuf. Expect growth only where a
	// plain request for it, on another socket, gets some.
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	_ = probe.SetReadBuffer(16 << 10)
	_ = probe.SetReadBuffer(socketBufferSize)
	grows := receiveBuffer(t, probe) > before
	probe.Close()
	if grows && after <= before {
		t.Fatal("receive buffer not raised:", before, "to", after)
	}

	large, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer large.Close()
	_ = large.SetReadBuffer(socketBufferSize + 1<<20)
	set := receiveBuffer(t, large)
	if set <= socketBufferSize {
		t.Skip("the kernel won't grant a buffer above socketBufferSize here:", set)
	}
	configureSocketBuffers(large)
	if after := receiveBuffer(t, large); after < set {
		t.Fatal("a larger buffer was lowered:", set, "to", after)
	}
}
