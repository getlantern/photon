package transport

import (
	"errors"
	"net"
	"net/netip"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// With IP_RECVERR the kernel queues each ICMP error a socket's datagrams
// draw, which is how an ICMP Packet Too Big reaches the size search
// (RFC 9000 §14.2.1). It also leaves the error on the socket, and the next
// send or receive on it, whichever datagram that is for, fails with it once.
// So every send retries such a failure (deferredSend), the reader
// skips it, and whoever sees one drains the queue: queued errors are charged
// to the socket's receive buffer.

// enableUDPErrorQueue turns on IP_RECVERR (and IPV6_RECVERR) where the
// socket's family uses it, and returns what was set before. It is best
// effort: without it, sizes are found by probing alone, as before.
func enableUDPErrorQueue(fd int, v4, v6 bool) (prior errorQueueOptions) {
	if v6 {
		prior.v6, _ = unix.GetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_RECVERR)
		_ = unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_RECVERR, 1)
	}
	if v4 {
		prior.v4, _ = unix.GetsockoptInt(fd, unix.IPPROTO_IP, unix.IP_RECVERR)
		_ = unix.SetsockoptInt(fd, unix.IPPROTO_IP, unix.IP_RECVERR, 1)
	}
	return prior
}

// errorQueueOptions are a socket's IP_RECVERR and IPV6_RECVERR values.
type errorQueueOptions struct{ v4, v6 int }

// udpErrorQueuePrior keeps a socket's options from before photon set them,
// for disableUDPErrorQueue to put back.
var udpErrorQueuePrior sync.Map // *net.UDPConn → errorQueueOptions

// rememberUDPErrorQueue keeps the first configuration's prior, zero
// included: a socket configured again, once per shard, already has photon's
// own value. The reader's exit, or a failed start, takes the entry.
func rememberUDPErrorQueue(socket *net.UDPConn, prior errorQueueOptions) {
	udpErrorQueuePrior.LoadOrStore(socket, prior)
}

// disableUDPErrorQueue clears what ICMP left on the socket and puts
// IP_RECVERR back as it was, for a socket the application keeps after
// photon is done with it.
func disableUDPErrorQueue(socket *net.UDPConn) {
	var prior errorQueueOptions
	if v, ok := udpErrorQueuePrior.LoadAndDelete(socket); ok {
		prior = v.(errorQueueOptions)
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return
	}
	// Turning the options off purges the whole queue, which a bounded
	// drain might not; the error left on the socket goes with SO_ERROR.
	// Then the application's own values go back.
	_ = raw.Control(func(fd uintptr) {
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_IPV6, unix.IPV6_RECVERR, 0)
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_RECVERR, 0)
		_, _ = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_ERROR)
		if prior.v6 != 0 {
			_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_IPV6, unix.IPV6_RECVERR, prior.v6)
		}
		if prior.v4 != 0 {
			_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_RECVERR, prior.v4)
		}
	})
}

// deferredSocketError reports an errno the kernel converts an ICMP error to
// (icmp_err_convert, icmpv6_err_convert). With IP_RECVERR any of them can
// come from a message about another datagram, so it isn't this call's own.
func deferredSocketError(err error) bool {
	if err == nil {
		return false // before errno is declared: errors.As moves it to the heap
	}
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case unix.ECONNREFUSED, unix.EHOSTUNREACH, unix.ENETUNREACH, unix.EHOSTDOWN,
		unix.ENONET, unix.EMSGSIZE, unix.EPROTO, unix.EACCES, unix.ENOPROTOOPT,
		unix.EOPNOTSUPP:
		return true
	}
	return false
}

// icmpOnlyError reports an errno only ICMP gives an unconnected UDP
// socket: its own sends and receives never fail with these. So one is
// another datagram's even when the queue is empty, as it is when the
// kernel couldn't queue the message because the receive buffer was full
// (sock_queue_err_skb) but still left the error on the socket. photon
// never connects its UDP sockets.
func icmpOnlyError(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case unix.ECONNREFUSED, unix.EHOSTDOWN, unix.ENONET, unix.EPROTO:
		return true
	}
	return false
}

// udpDroppedLocally reports a send the kernel dropped on a full local
// queue. Linux reports that as ENOBUFS only with IP_RECVERR (udp_send_skb);
// without it the send succeeds and loss recovery resends the data, so with
// it the send still counts as made.
func udpDroppedLocally(err error) bool { return errors.Is(err, unix.ENOBUFS) }

// deferredWriteRetries bounds the retries of one send. The failed call and
// the drain take the queued errors off the socket, so one retry is enough
// unless more ICMP arrives in between.
const deferredWriteRetries = 2

// deferredSend settles one send on a socket with IP_RECVERR, telling the
// datagram's own failure from one ICMP about other datagrams left on the
// socket. A local EMSGSIZE queues a local-origin entry, so it is the
// datagram's own at once. Any other failure is retried after draining. If
// the last retry still fails with an error that is ICMP's (icmpOnlyError, or
// one with the errno of an ICMP error the drain after it found: the kernel
// fails the call with the latest ICMP's errno), the socket is being sent
// ICMP faster than a send can get between them, and the datagram counts as
// sent, for loss recovery to resend, rather than letting anyone's ICMP fail
// it. A routing error (EHOSTUNREACH, ENETUNREACH, EACCES, EMSGSIZE) with
// nothing queued after it is the datagram's own.
//
// Another goroutine's drain can take the local-origin entry of its own
// oversized send, so a send failing with ICMP's EMSGSIZE at that moment is
// taken for an oversized one: rare, and the size search recovers.
type deferredSend struct {
	retries int
	icmp    bool // the last failure was ICMP's
}

// again drains socket's error queue after a send failed with err, and
// reports whether to retry the send.
func (d *deferredSend) again(socket *net.UDPConn, err error) bool {
	if !deferredSocketError(err) {
		return false
	}
	return d.after(drainUDPErrorQueue(socket), err)
}

// after is again's decision, given what the drain found.
func (d *deferredSend) after(found drained, err error) bool {
	if found.localTooBig && errors.Is(err, unix.EMSGSIZE) {
		return false
	}
	d.icmp = icmpOnlyError(err) || found.errnos.has(err)
	d.retries++
	return d.retries <= deferredWriteRetries
}

// settle is the send's result: n and err, or size bytes sent if the kernel
// dropped the datagram on a full local queue or only ICMP about other
// datagrams kept it from going.
func (d *deferredSend) settle(n, size int, err error) (int, error) {
	if err == nil {
		return n, nil
	}
	if udpDroppedLocally(err) || d.icmp && d.retries > deferredWriteRetries && deferredSocketError(err) {
		return size, nil
	}
	return n, err
}

// drained is what a drain of the error queue found.
type drained struct {
	icmp        bool     // errors ICMP reported, about any datagram
	localTooBig bool     // a local EMSGSIZE: a send larger than the interface allows
	errnos      errnoSet // the errnos of the ICMP errors
}

// errnoSet is a set of errno values below 256, all ICMP converts to.
type errnoSet [4]uint64

func (s *errnoSet) add(errno uint32) {
	if errno < 256 {
		s[errno/64] |= 1 << (errno % 64)
	}
}

// has reports whether err's errno is in the set.
func (s *errnoSet) has(err error) bool {
	var errno syscall.Errno
	return errors.As(err, &errno) && errno < 256 && s[errno/64]&(1<<(errno%64)) != 0
}

// errorQueueDrainLimit bounds one drain; the queue itself is bounded by the
// socket's receive buffer.
const errorQueueDrainLimit = 1024

// udpErrorSinks maps a socket with a reader to where its Packet Too Big
// messages go. A send that drains the queue finds the sink here.
var udpErrorSinks sync.Map // *net.UDPConn → func(packetTooBig)

func registerUDPErrorSink(socket *net.UDPConn, sink func(packetTooBig)) {
	udpErrorSinks.Store(socket, sink)
}

func unregisterUDPErrorSink(socket *net.UDPConn) { udpErrorSinks.Delete(socket) }

// drainUDPErrorQueue reads socket's queued errors until none is left,
// handing each Packet Too Big to the socket's sink and dropping the rest.
func drainUDPErrorQueue(socket *net.UDPConn) (found drained) {
	raw, err := socket.SyscallConn()
	if err != nil {
		return found
	}
	var sink func(packetTooBig)
	if s, ok := udpErrorSinks.Load(socket); ok {
		sink = s.(func(packetTooBig))
	}
	_ = raw.Control(func(fd uintptr) {
		var data [packetTooBigQuote]byte
		var oob [256]byte
		for range errorQueueDrainLimit {
			n, oobn, _, from, err := unix.Recvmsg(int(fd), data[:], oob[:], unix.MSG_ERRQUEUE|unix.MSG_DONTWAIT)
			if err != nil {
				return
			}
			origin, errno := errorOrigin(oob[:oobn])
			switch origin {
			case unix.SO_EE_ORIGIN_ICMP, unix.SO_EE_ORIGIN_ICMP6:
				found.icmp = true
				found.errnos.add(errno)
			case unix.SO_EE_ORIGIN_LOCAL:
				found.localTooBig = true
			}
			if notice, ok := parsePacketTooBig(data[:min(n, len(data))], oob[:oobn], from); ok && sink != nil {
				sink(notice)
			}
		}
	})
	return found
}

// errorOrigin is where an error-queue entry came from, SO_EE_ORIGIN_*, and
// the errno it carries.
func errorOrigin(oob []byte) (origin uint8, errno uint32) {
	messages, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return unix.SO_EE_ORIGIN_NONE, 0
	}
	for _, m := range messages {
		if (m.Header.Level == unix.IPPROTO_IP && m.Header.Type == unix.IP_RECVERR ||
			m.Header.Level == unix.IPPROTO_IPV6 && m.Header.Type == unix.IPV6_RECVERR) &&
			len(m.Data) >= int(unsafe.Sizeof(unix.SockExtendedErr{})) {
			e := (*unix.SockExtendedErr)(unsafe.Pointer(&m.Data[0]))
			return e.Origin, e.Errno
		}
	}
	return unix.SO_EE_ORIGIN_NONE, 0
}

// parsePacketTooBig reads one error-queue entry: an ICMP Fragmentation
// Needed or ICMPv6 Packet Too Big with a usable MTU, from the network rather
// than the local stack.
func parsePacketTooBig(quoted, oob []byte, from unix.Sockaddr) (packetTooBig, bool) {
	messages, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return packetTooBig{}, false
	}
	for _, m := range messages {
		if !(m.Header.Level == unix.IPPROTO_IP && m.Header.Type == unix.IP_RECVERR) &&
			!(m.Header.Level == unix.IPPROTO_IPV6 && m.Header.Type == unix.IPV6_RECVERR) {
			continue
		}
		if len(m.Data) < int(unsafe.Sizeof(unix.SockExtendedErr{})) {
			continue
		}
		e := (*unix.SockExtendedErr)(unsafe.Pointer(&m.Data[0]))
		var header int
		switch {
		case e.Origin == unix.SO_EE_ORIGIN_ICMP && e.Type == 3 && e.Code == 4:
			header = 20 + 8
		case e.Origin == unix.SO_EE_ORIGIN_ICMP6 && e.Type == 2:
			header = 40 + 8
		default:
			continue
		}
		peer, ok := sockaddrToAddrPort(from)
		if !ok || int(e.Info) <= header {
			return packetTooBig{}, false
		}
		notice := packetTooBig{peer: peer, limit: int(e.Info) - header}
		if src, ok := receivedPacketSource(oob); ok {
			// Packet info on an error names the address the quoted
			// datagram left from.
			notice.source = src.addr
		}
		notice.n = copy(notice.quoted[:], quoted)
		return notice, true
	}
	return packetTooBig{}, false
}

func sockaddrToAddrPort(from unix.Sockaddr) (netip.AddrPort, bool) {
	switch a := from.(type) {
	case *unix.SockaddrInet4:
		return netip.AddrPortFrom(netip.AddrFrom4(a.Addr), uint16(a.Port)), true
	case *unix.SockaddrInet6:
		// The zone is named as the reader names it (sockaddrAddrPort), so a
		// scoped peer matches its path's remote address.
		addr := netip.AddrFrom16(a.Addr)
		if a.ZoneId != 0 {
			addr = addr.WithZone(zoneName(int(a.ZoneId)))
		}
		return canonicalPeer(netip.AddrPortFrom(addr, uint16(a.Port))), true
	}
	return netip.AddrPort{}, false
}
