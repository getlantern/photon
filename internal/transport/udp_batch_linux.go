//go:build linux

package transport

import (
	"errors"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// receiveBatch is how many datagrams one recvmmsg call can return
// (docs/LINUX_IO.md, phase A); quic-go reads 8.
const receiveBatch = 8

// mmsghdr is struct mmsghdr: golang.org/x/sys/unix has Mmsghdr only from
// v0.49.
type mmsghdr struct {
	hdr unix.Msghdr
	len uint32 // Go's alignment pads the struct as C's does, on 32- and 64-bit
}

// batchReader reads a socket's datagrams with recvmmsg, up to receiveBatch
// per call, each into its own pooled readBuffer, and hands them out one at a
// time. It returns what is queued without waiting for a full batch, and
// parks in the poller only when nothing is. Reader goroutine only.
type batchReader struct {
	raw   syscall.RawConn
	msgs  [receiveBatch]mmsghdr
	iovs  [receiveBatch]unix.Iovec
	names [receiveBatch]unix.RawSockaddrInet6
	oobs  [receiveBatch][128]byte
	bufs  [receiveBatch]*readBuffer
	count int // datagrams the last call returned
	next  int // the next of them to hand out
	// recv is b.recvmmsg as a method value, made once: a closure passed to
	// RawConn.Read per call would allocate for every datagram.
	recv    func(fd uintptr) bool
	got     int        // recvmmsg's result, for fill
	callErr error      // its error, for fill
	gro     *groReader // set when the socket uses UDP_GRO (udp_gro_linux.go)
}

// newBatchReader returns a batch reader for a UDP socket, or nil where
// recvmmsg can't be used: the reader then reads one datagram at a time.
func newBatchReader(socket *net.UDPConn) *batchReader {
	if socket == nil {
		return nil
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return nil
	}
	b := &batchReader{raw: raw}
	b.recv = b.recvmmsg
	return b
}

// recvmmsg is the RawConn.Read callback: false asks the poller to wait.
func (b *batchReader) recvmmsg(fd uintptr) bool {
	if b.gro != nil {
		b.gro.prepare(b)
	}
	for {
		var got int
		var errno unix.Errno
		if b.gro != nil {
			got, errno = b.gro.receive(b, fd)
		} else {
			r, _, e := unix.Syscall6(unix.SYS_RECVMMSG, fd, uintptr(unsafe.Pointer(&b.msgs[0])), receiveBatch, unix.MSG_DONTWAIT, 0, 0)
			got, errno = int(r), e
		}
		switch errno {
		case 0:
			b.got = got
		case unix.EINTR:
			// Interrupted, maybe with datagrams still queued: try again, as
			// the net package does. Waiting in the edge-triggered poller
			// instead could stall until new traffic arrived.
			continue
		case unix.EAGAIN:
			if b.gro != nil {
				b.gro.park(b)
			}
			return false // nothing queued: wait in the poller
		default:
			b.callErr = errno
		}
		return true
	}
}

// errBatchUnsupported reports a kernel without recvmmsg: the caller falls
// back to single reads.
var errBatchUnsupported = errors.New("quic: recvmmsg unsupported")

// read returns the next datagram: its pooled buffer, which the caller now
// owns, its length, its control messages (valid until the next read), its
// flags and its sender. With UDP_GRO on, a datagram too large for a pooled
// buffer comes with none; oversized has it.
func (b *batchReader) read() (buffer *readBuffer, n int, oob []byte, flags int, peer netip.AddrPort, err error) {
	if b.next == b.count {
		if err := b.fill(); err != nil {
			return nil, 0, nil, 0, netip.AddrPort{}, err
		}
	}
	if b.gro != nil {
		buffer, n, oob, flags, peer = b.gro.read(b)
		return buffer, n, oob, flags, peer, nil
	}
	i := b.next
	b.next++
	m := &b.msgs[i]
	buffer, b.bufs[i] = b.bufs[i], nil
	n = int(m.len)
	oob = b.oobs[i][:m.hdr.Controllen]
	flags = int(m.hdr.Flags)
	peer = sockaddrAddrPort(&b.names[i])
	return buffer, n, oob, flags, peer, nil
}

// fill makes one recvmmsg call, waiting in the poller while nothing is
// queued.
func (b *batchReader) fill() error {
	for i := range b.msgs {
		if b.gro != nil {
			break // recvmmsg prepares its own
		}
		if b.bufs[i] == nil {
			b.bufs[i] = udpReadBuffers.Get().(*readBuffer)
		}
		b.iovs[i] = unix.Iovec{Base: &b.bufs[i][0]}
		b.iovs[i].SetLen(len(b.bufs[i]))
		b.resetMessage(i)
	}
	b.got, b.callErr = 0, nil
	if err := b.raw.Read(b.recv); err != nil {
		return err
	}
	count, callErr := b.got, b.callErr
	if callErr != nil {
		if callErr == unix.ENOSYS {
			return errBatchUnsupported
		}
		return &net.OpError{Op: "read", Net: "udp", Err: callErr}
	}
	b.count, b.next = count, 0
	return nil
}

// resetMessage readies message i for a call: the kernel overwrote its lengths
// and flags in the last one.
func (b *batchReader) resetMessage(i int) {
	b.msgs[i] = mmsghdr{hdr: unix.Msghdr{
		Name:    (*byte)(unsafe.Pointer(&b.names[i])),
		Namelen: uint32(unsafe.Sizeof(b.names[i])),
		Iov:     &b.iovs[i],
		Control: &b.oobs[i][0],
	}}
	b.msgs[i].hdr.SetIovlen(1)
	b.msgs[i].hdr.SetControllen(len(b.oobs[i]))
}

// pending reports datagrams the last call returned that aren't handed out
// yet.
func (b *batchReader) pending() bool { return b.next < b.count }

// release returns the buffers the reader still holds. A nil reader holds
// none.
func (b *batchReader) release() {
	if b == nil {
		return
	}
	for i, buffer := range b.bufs {
		releaseReadBuffer(buffer)
		b.bufs[i] = nil
	}
	if b.gro != nil {
		b.gro.park(b)
	}
	b.count, b.next = 0, 0
}

// sockaddrAddrPort converts a received sender address as the net package
// does (ReadMsgUDPAddrPort): an IPv4-mapped IPv6 sender keeps its mapped
// form, and an IPv6 zone is the interface's name.
func sockaddrAddrPort(name *unix.RawSockaddrInet6) netip.AddrPort {
	switch name.Family {
	case unix.AF_INET:
		v4 := (*unix.RawSockaddrInet4)(unsafe.Pointer(name))
		return netip.AddrPortFrom(netip.AddrFrom4(v4.Addr), networkPort(&v4.Port))
	case unix.AF_INET6:
		port := networkPort(&name.Port)
		addr := netip.AddrFrom16(name.Addr)
		if name.Scope_id != 0 {
			addr = addr.WithZone(zoneName(int(name.Scope_id)))
		}
		return netip.AddrPortFrom(addr, port)
	}
	return netip.AddrPort{}
}

// networkPort reads a port stored in network byte order.
func networkPort(p *uint16) uint16 {
	b := (*[2]byte)(unsafe.Pointer(p))
	return uint16(b[0])<<8 | uint16(b[1])
}

// zoneNames caches interface names by index for IPv6 zones, refreshing
// each a minute after it was resolved, as the net package's own cache does:
// an interface can be renamed and keep its index, and the zone must match
// what ReadMsgUDPAddrPort would report for the same peer.
var zoneNames sync.Map // interface index -> zoneEntry

type zoneEntry struct {
	name     string
	resolved time.Time
}

const zoneRefresh = time.Minute

func zoneName(index int) string {
	if entry, ok := zoneNames.Load(index); ok {
		if e := entry.(zoneEntry); time.Since(e.resolved) < zoneRefresh {
			return e.name
		}
	}
	name := strconv.Itoa(index)
	if iface, err := net.InterfaceByIndex(index); err == nil {
		name = iface.Name
	}
	zoneNames.Store(index, zoneEntry{name, time.Now()})
	return name
}
