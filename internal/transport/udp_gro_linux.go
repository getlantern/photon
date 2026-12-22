//go:build linux

package transport

import (
	"net/netip"
	"os"
	"sync"
	"unsafe"

	"golang.org/x/sys/unix"
)

// groWanted reports whether sockets use UDP_GRO receive (docs/UDP_GRO.md): the
// kernel hands over a run of a flow's equal-sized datagrams as one message.
// That is safe only where the kernel never merges datagrams whose ECN marks
// differ (udp_gro_kernel_linux.go). A variable for tests.
var groWanted = sync.OnceValue(func() bool {
	return groSetting(os.Getenv, groKernelSafe)
})

// groSetting applies the switches: PHOTON_DISABLE_GRO turns it off, and
// PHOTON_GRO=1 turns it on for a kernel photon doesn't recognise as safe, which
// scripts/udp-gro-check can test. Otherwise the kernel decides.
func groSetting(getenv func(string) string, kernelSafe func() bool) bool {
	switch {
	case getenv("PHOTON_DISABLE_GRO") != "":
		return false
	case getenv("PHOTON_GRO") == "1":
		return true
	}
	return kernelSafe()
}

// groBatch is how many messages one recvmmsg call takes with UDP_GRO on. Each
// can hold up to 64 KiB of datagrams, so fewer are needed than without.
const groBatch = 4

// groBuffers are one call's message buffers. Any shorter, and a merged
// message would lose the datagrams past the end.
type groBuffers [groBatch][65535]byte

// groBufferPool shares them between readers: a reader takes them to read and
// gives them back before it parks, so an idle socket holds none.
var groBufferPool = sync.Pool{New: func() any { return new(groBuffers) }}

// groReader is a batchReader's state with UDP_GRO on.
type groReader struct {
	bufs *groBuffers // nil while parked
	off  int         // where the next datagram starts in message batchReader.next
	// single: recvmmsg isn't available, so each call is one recvmsg. The
	// ordinary fallback's 2 KiB reads would truncate merged messages.
	single bool
	// oversized is the datagram read just returned, when it doesn't fit a
	// readBuffer. Valid until the next read.
	oversized []byte
}

// enableGRO sets UDP_GRO on the socket, if it is wanted and usable. The
// caller must own the socket: a merged message left queued when a lent one
// went back would reach the application as a single datagram.
func (b *batchReader) enableGRO() {
	if b == nil || !groWanted() {
		return
	}
	_ = b.raw.Control(func(fd uintptr) {
		if unix.SetsockoptInt(int(fd), unix.IPPROTO_UDP, unix.UDP_GRO, 1) == nil {
			b.gro = new(groReader)
		}
	})
}

// merges reports whether a read can return several datagrams as one message,
// which only the batch reader can split.
func (b *batchReader) merges() bool { return b != nil && b.gro != nil }

// oversized returns the datagram behind a read that returned no buffer.
func (b *batchReader) oversized() []byte { return b.gro.oversized }

// prepare points the call's messages at the reader's buffers, taking them
// from the pool after a park.
func (g *groReader) prepare(b *batchReader) {
	if g.bufs == nil {
		g.bufs = groBufferPool.Get().(*groBuffers)
	}
	g.off, g.oversized = 0, nil
	for i := range g.bufs {
		b.iovs[i] = unix.Iovec{Base: &g.bufs[i][0]}
		b.iovs[i].SetLen(len(g.bufs[i]))
		b.resetMessage(i)
	}
}

// receive makes one receive call into the prepared messages, returning how many
// it filled.
func (g *groReader) receive(b *batchReader, fd uintptr) (int, unix.Errno) {
	if !g.single {
		n, errno := uintptr(0), unix.ENOSYS
		if !recvmmsgMissing {
			n, _, errno = unix.Syscall6(unix.SYS_RECVMMSG, fd, uintptr(unsafe.Pointer(&b.msgs[0])), groBatch, unix.MSG_DONTWAIT, 0, 0)
		}
		if errno != unix.ENOSYS {
			return int(n), errno
		}
		g.single = true
	}
	n, _, errno := unix.Syscall(unix.SYS_RECVMSG, fd, uintptr(unsafe.Pointer(&b.msgs[0].hdr)), unix.MSG_DONTWAIT)
	if errno != 0 {
		return 0, errno
	}
	b.msgs[0].len = uint32(n)
	return 1, 0
}

// recvmmsgMissing makes receive act as on a system without recvmmsg, for tests.
var recvmmsgMissing bool

// park gives the buffers back while nothing is queued.
func (g *groReader) park(b *batchReader) {
	if g.bufs == nil {
		return
	}
	for i := range g.bufs {
		b.iovs[i] = unix.Iovec{}
	}
	groBufferPool.Put(g.bufs)
	g.bufs, g.oversized = nil, nil
}

// read returns the next datagram, copied into its own pooled buffer so that
// everything after the reader owns one buffer per datagram, as without
// UDP_GRO. One too large for that has a nil buffer: see oversized.
func (g *groReader) read(b *batchReader) (buffer *readBuffer, n int, oob []byte, flags int, peer netip.AddrPort) {
	i := b.next
	m := &b.msgs[i]
	oob, flags, peer = b.oobs[i][:m.hdr.Controllen], int(m.hdr.Flags), sockaddrAddrPort(&b.names[i])
	rest := g.bufs[i][g.off:m.len]
	size := len(rest)
	if s := groSegmentSize(oob); s > 0 && s < size {
		size = s
	}
	datagram := rest[:size]
	if g.off += size; g.off >= int(m.len) {
		g.off = 0
		b.next++
	}
	g.oversized = nil
	if size > len(buffer) {
		g.oversized = datagram
		return nil, size, oob, flags, peer
	}
	buffer = udpReadBuffers.Get().(*readBuffer)
	return buffer, copy(buffer[:], datagram), oob, flags, peer
}

// groSegmentSize returns the size of a merged message's datagrams (the last
// may be shorter), or 0 for a message the kernel didn't merge.
func groSegmentSize(oob []byte) int {
	for len(oob) >= unix.SizeofCmsghdr {
		h := (*unix.Cmsghdr)(unsafe.Pointer(&oob[0]))
		length := int(h.Len)
		if length < unix.CmsgLen(0) || length > len(oob) {
			return 0
		}
		if h.Level == unix.IPPROTO_UDP && h.Type == unix.UDP_GRO && length >= unix.CmsgLen(4) {
			return int(*(*int32)(unsafe.Pointer(&oob[unix.CmsgLen(0)])))
		}
		next := unix.CmsgSpace(length - unix.CmsgLen(0))
		if next >= len(oob) {
			return 0
		}
		oob = oob[next:]
	}
	return 0
}
