//go:build linux || darwin

package transport

import (
	"encoding/binary"
	"net/netip"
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
// destination address. It fails only if neither family accepts the option.
func configureReceivePacketInfo(socket socketController) error {
	raw, err := socket.SyscallConn()
	if err != nil {
		return err
	}
	var v4, v6 error = unix.EINVAL, unix.EINVAL
	if err := raw.Control(func(fd uintptr) {
		address, err := unix.Getsockname(int(fd))
		if err != nil {
			v4 = err
			return
		}
		switch address.(type) {
		case *unix.SockaddrInet4:
			v4 = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, udpReceivePacketInfo4, 1)
		case *unix.SockaddrInet6:
			v6 = unix.SetsockoptInt(int(fd), unix.IPPROTO_IPV6, unix.IPV6_RECVPKTINFO, 1)
			if only6, err := unix.GetsockoptInt(int(fd), unix.IPPROTO_IPV6, unix.IPV6_V6ONLY); err == nil && only6 == 0 {
				v4 = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, udpReceivePacketInfo4, 1)
			}
		}
	}); err != nil {
		return err
	}
	if v4 != nil && v6 != nil {
		return v4
	}
	return nil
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
			return packetSource{addr: netip.AddrFrom16([16]byte(data[:16])).Unmap(), ifindex: binary.NativeEndian.Uint32(data[16:])}, true
		}
	}
	return packetSource{}, false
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
