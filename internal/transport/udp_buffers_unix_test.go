//go:build linux || darwin

package transport

import (
	"net"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

func socketBuffer(t *testing.T, c *net.UDPConn, opt int) int {
	t.Helper()
	raw, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var size int
	var serr error
	if err := raw.Control(func(fd uintptr) { size, serr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, opt) }); err != nil || serr != nil {
		t.Fatal(err, serr)
	}
	return grantedBuffer(size)
}

func receiveBuffer(t *testing.T, c *net.UDPConn) int { return socketBuffer(t, c, unix.SO_RCVBUF) }

// syscallOnly exposes a socket's SyscallConn and nothing else: a wrapper
// without SetReadBuffer or SetWriteBuffer.
type syscallOnly struct{ c *net.UDPConn }

func (s syscallOnly) SyscallConn() (syscall.RawConn, error) { return s.c.SyscallConn() }

// Both buffers, through a socket's setters or only its SyscallConn, are
// raised where the kernel allows growth and never lowered.
func TestConfigureSocketBuffersBothDirections(t *testing.T) {
	listen := func() *net.UDPConn {
		c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	for _, opt := range []struct {
		name string
		opt  int
		set  func(*net.UDPConn, int) error
	}{
		{"receive", unix.SO_RCVBUF, (*net.UDPConn).SetReadBuffer},
		{"send", unix.SO_SNDBUF, (*net.UDPConn).SetWriteBuffer},
	} {
		// Whether this kernel lets a plain request grow the buffer.
		probe := listen()
		_ = opt.set(probe, 16<<10)
		floor := socketBuffer(t, probe, opt.opt)
		_ = opt.set(probe, socketBufferSize)
		grows := socketBuffer(t, probe, opt.opt) > floor
		for _, path := range []struct {
			name string
			wrap func(*net.UDPConn) any
		}{
			{"setters", func(c *net.UDPConn) any { return c }},
			{"syscall only", func(c *net.UDPConn) any { return syscallOnly{c} }},
		} {
			t.Run(opt.name+"/"+path.name, func(t *testing.T) {
				small := listen()
				_ = opt.set(small, 16<<10)
				before := socketBuffer(t, small, opt.opt)
				configureSocketBuffers(path.wrap(small))
				after := socketBuffer(t, small, opt.opt)
				if after < before || (grows && after <= before) {
					t.Fatal("buffer", before, "to", after, "where growth is", grows)
				}
				large := listen()
				_ = opt.set(large, socketBufferSize+1<<20)
				set := socketBuffer(t, large, opt.opt)
				configureSocketBuffers(path.wrap(large))
				if after := socketBuffer(t, large, opt.opt); after < set {
					t.Fatal("a larger buffer was lowered:", set, "to", after)
				}
			})
		}
	}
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

// Where the system maximum can't be read, as in a container's network
// namespace, a small buffer is still raised wherever a plain request grows
// it, and a buffer above socketBufferSize is left alone.
func TestRaiseSocketBuffersWithoutAKnownMaximum(t *testing.T) {
	unknown := func(int) (int, bool) { return 0, false }
	listen := func() *net.UDPConn {
		c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	probe := listen()
	_ = probe.SetReadBuffer(16 << 10)
	floor := receiveBuffer(t, probe)
	_ = probe.SetReadBuffer(socketBufferSize)
	grows := receiveBuffer(t, probe) > floor

	small := listen()
	_ = small.SetReadBuffer(16 << 10)
	before := receiveBuffer(t, small)
	if !raiseSocketBuffersWith(small, unknown) {
		t.Fatal("socket not reached")
	}
	after := receiveBuffer(t, small)
	if after < before || (grows && after <= before) {
		t.Fatal("receive buffer", before, "to", after, "where growth is", grows)
	}
	large := listen()
	_ = large.SetReadBuffer(socketBufferSize + 1<<20)
	set := receiveBuffer(t, large)
	raiseSocketBuffersWith(large, unknown)
	if got := receiveBuffer(t, large); got < set {
		t.Fatal("a larger buffer was lowered:", set, "to", got)
	}
}
