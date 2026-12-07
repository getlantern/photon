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
// socket's family uses it. It is best effort: without it, sizes are found by
// probing alone, as before.
func enableUDPErrorQueue(fd int, v4, v6 bool) {
	if v6 {
		_ = unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_RECVERR, 1)
	}
	if v4 {
		_ = unix.SetsockoptInt(fd, unix.IPPROTO_IP, unix.IP_RECVERR, 1)
	}
}

// disableUDPErrorQueue turns IP_RECVERR off again and empties the queue,
// for a socket the application keeps after photon is done with it.
func disableUDPErrorQueue(socket *net.UDPConn) {
	raw, err := socket.SyscallConn()
	if err != nil {
		return
	}
	if raw.Control(func(fd uintptr) {
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_IPV6, unix.IPV6_RECVERR, 0)
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_RECVERR, 0)
	}) != nil {
		return
	}
	drainUDPErrorQueue(socket)
}

// deferredSocketError reports an errno the kernel converts an ICMP error to
// (icmp_err_convert, icmpv6_err_convert). With IP_RECVERR any of them can
// come from a message about another datagram, so it isn't this call's own.
func deferredSocketError(err error) bool {
	var errno syscall.Errno
	if err == nil || !errors.As(err, &errno) {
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
// datagram's own at once. Any other failure is retried after draining; if
// the retries run out while the drains keep finding ICMP errors, the socket
// is being sent ICMP faster than a send can get between them, and the
// datagram counts as sent, for loss recovery to resend, rather than letting
// anyone's ICMP fail it. A failure with nothing queued is the datagram's own.
type deferredSend struct {
	retries int
	icmp    bool // a drain found ICMP errors
}

// again drains socket's error queue after a send failed with err, and
// reports whether to retry the send.
func (d *deferredSend) again(socket *net.UDPConn, err error) bool {
	if !deferredSocketError(err) {
		return false
	}
	found := drainUDPErrorQueue(socket)
	if found.localTooBig && errors.Is(err, unix.EMSGSIZE) {
		return false
	}
	d.icmp = d.icmp || found.icmp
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
	icmp        bool // errors ICMP reported, about any datagram
	localTooBig bool // a local EMSGSIZE: a send larger than the interface allows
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
			switch errorOrigin(oob[:oobn]) {
			case unix.SO_EE_ORIGIN_ICMP, unix.SO_EE_ORIGIN_ICMP6:
				found.icmp = true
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

// errorOrigin is where an error-queue entry came from: SO_EE_ORIGIN_*.
func errorOrigin(oob []byte) uint8 {
	messages, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return unix.SO_EE_ORIGIN_NONE
	}
	for _, m := range messages {
		if (m.Header.Level == unix.IPPROTO_IP && m.Header.Type == unix.IP_RECVERR ||
			m.Header.Level == unix.IPPROTO_IPV6 && m.Header.Type == unix.IPV6_RECVERR) &&
			len(m.Data) >= int(unsafe.Sizeof(unix.SockExtendedErr{})) {
			return (*unix.SockExtendedErr)(unsafe.Pointer(&m.Data[0])).Origin
		}
	}
	return unix.SO_EE_ORIGIN_NONE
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
		return canonicalPeer(netip.AddrPortFrom(netip.AddrFrom16(a.Addr), uint16(a.Port))), true
	}
	return netip.AddrPort{}, false
}
