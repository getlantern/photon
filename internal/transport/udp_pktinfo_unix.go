//go:build linux || darwin

package transport

import (
	"encoding/binary"
	"net/netip"
	"strconv"
	"unsafe"

	"golang.org/x/sys/unix"
)

const udpSupportsPacketInfo = true

// packetSource is the local address a datagram arrived on, and the one a reply
// must leave from. A wildcard socket learns it from packet info; the zero value
// lets the kernel choose, as for a socket bound to a concrete address.
type packetSource struct {
	addr    netip.Addr
	ifindex uint32
}

// configureReceivePacketInfo asks a wildcard socket to report each datagram's
// destination address, and reports whether an IPv6 socket is IPv6-only. An
// IPv6 socket needs only IPV6_RECVPKTINFO: Linux and macOS report a
// dual-stack socket's IPv4 datagrams through it as v4-mapped addresses
// (TestWildcardSocketsUsePathEngine's dual-stack case). Any failure means the
// socket can't learn every datagram's destination.
func configureReceivePacketInfo(socket socketController) (v6Only bool, err error) {
	raw, err := socket.SyscallConn()
	if err != nil {
		return false, err
	}
	var setErr error
	if err := raw.Control(func(fd uintptr) {
		address, err := unix.Getsockname(int(fd))
		if err != nil {
			setErr = err
			return
		}
		switch address.(type) {
		case *unix.SockaddrInet4:
			setErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, udpReceivePacketInfo4, 1)
		case *unix.SockaddrInet6:
			if setErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_IPV6, unix.IPV6_RECVPKTINFO, 1); setErr != nil {
				return
			}
			only6, err := unix.GetsockoptInt(int(fd), unix.IPPROTO_IPV6, unix.IPV6_V6ONLY)
			setErr, v6Only = err, only6 != 0
		default:
			setErr = unix.EAFNOSUPPORT
		}
	}); err != nil {
		return false, err
	}
	if setErr != nil {
		return false, setErr
	}
	return v6Only, nil
}

// receivedPacketSource returns the destination address in a datagram's packet
// info, unmapped. ok is false when the datagram carries none.
func receivedPacketSource(oob []byte) (packetSource, bool) {
	for len(oob) > 0 {
		h, data, rest, err := unix.ParseOneSocketControlMessage(oob)
		if err != nil {
			return packetSource{}, false
		}
		oob = rest
		switch {
		case h.Level == unix.IPPROTO_IP && h.Type == unix.IP_PKTINFO:
			// struct in_pktinfo { ifindex; spec_dst; addr }: addr is the
			// header destination, the same on Linux and Darwin.
			if len(data) != 12 {
				return packetSource{}, false
			}
			return packetSource{addr: netip.AddrFrom4([4]byte(data[8:12])), ifindex: binary.NativeEndian.Uint32(data)}, true
		case h.Level == unix.IPPROTO_IPV6 && h.Type == unix.IPV6_PKTINFO:
			// struct in6_pktinfo { addr; ifindex }
			if len(data) != 20 {
				return packetSource{}, false
			}
			src := packetSource{addr: netip.AddrFrom16([16]byte(data[:16])).Unmap(), ifindex: binary.NativeEndian.Uint32(data[16:])}
			if src.addr.Is6() && src.addr.IsLinkLocalUnicast() && src.ifindex != 0 {
				// A link-local address means nothing without its interface,
				// which its zone keeps for the path and for replies.
				src.addr = src.addr.WithZone(strconv.FormatUint(uint64(src.ifindex), 10))
			}
			return src, true
		}
	}
	return packetSource{}, false
}

// sourceAddress is the source for a reply from local, an address learned
// from packet info: a link-local one names its interface in its zone.
func sourceAddress(local netip.Addr) packetSource {
	src := packetSource{addr: local}
	if zone := local.Zone(); zone != "" {
		if index, err := strconv.ParseUint(zone, 10, 32); err == nil {
			src.ifindex = uint32(index)
		}
	}
	return src
}

// packetSourceControlSpace bounds encodePacketSource's output.
var packetSourceControlSpace = unix.CmsgSpace(20)

// encodePacketSource writes a control message that sends from src.addr. An IPv4
// source uses IP_PKTINFO even on a dual-stack IPv6 socket. It returns the bytes
// written: zero for the zero packetSource.
func encodePacketSource(control []byte, src packetSource) int {
	if !src.addr.IsValid() {
		return 0
	}
	header := (*unix.Cmsghdr)(unsafe.Pointer(&control[0]))
	body := control[unix.CmsgLen(0):]
	if src.addr.Is4() {
		header.Level, header.Type = unix.IPPROTO_IP, unix.IP_PKTINFO
		header.SetLen(unix.CmsgLen(12))
		clear(body[:12])
		binary.NativeEndian.PutUint32(body, src.ifindex)
		a := src.addr.As4()
		copy(body[4:8], a[:]) // ipi_spec_dst selects the source address
		return unix.CmsgSpace(12)
	}
	header.Level, header.Type = unix.IPPROTO_IPV6, unix.IPV6_PKTINFO
	header.SetLen(unix.CmsgLen(20))
	a := src.addr.As16()
	copy(body[:16], a[:])
	binary.NativeEndian.PutUint32(body[16:], src.ifindex)
	return unix.CmsgSpace(20)
}
