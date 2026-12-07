//go:build linux

package transport

import (
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"unsafe"

	"github.com/getlantern/photon/internal/recovery"
	"golang.org/x/sys/unix"
)

// maxGSOSegments is the kernel's limit on segments per UDP_SEGMENT send
// (UDP_MAX_SEGMENTS).
const maxGSOSegments = 64

// gsoSupported reports whether the kernel segments UDP sends on socket
// (UDP_SEGMENT, Linux 4.18).
func gsoSupported(socket *net.UDPConn) bool {
	raw, err := socket.SyscallConn()
	if err != nil {
		return false
	}
	var supported bool
	if err := raw.Control(func(fd uintptr) {
		_, err := unix.GetsockoptInt(int(fd), unix.IPPROTO_UDP, unix.UDP_SEGMENT)
		supported = err == nil
	}); err != nil {
		return false
	}
	return supported
}

// writeGSO sends data to peer as one system call that the kernel splits into
// datagrams of segment bytes, the last possibly shorter, every one carrying
// marking. It sends all of data or none of it.
func writeGSO(socket *net.UDPConn, data []byte, segment int, peer netip.AddrPort, marking recovery.ECNMark) (int, error) {
	return writeGSOFrom(socket, data, segment, peer, packetSource{}, marking)
}

// writeGSOFrom is writeGSO leaving from src when it is set.
func writeGSOFrom(socket *net.UDPConn, data []byte, segment int, peer netip.AddrPort, src packetSource, marking recovery.ECNMark) (int, error) {
	if marking > recovery.ECT0 {
		return 0, errors.New("quic: invalid outgoing ECN marking")
	}
	var control [128]byte
	size := unix.CmsgSpace(2)
	header := (*unix.Cmsghdr)(unsafe.Pointer(&control[0]))
	header.Level = unix.IPPROTO_UDP
	header.Type = unix.UDP_SEGMENT
	header.SetLen(unix.CmsgLen(2))
	binary.NativeEndian.PutUint16(control[unix.CmsgLen(0):], uint16(segment))
	size += encodeDatagramControl(control[size:], peer, src, marking)
	n, _, err := socket.WriteMsgUDPAddrPort(data, control[:size], peer)
	for attempt := 0; err != nil && retryDeferredSocketError(socket, err, attempt); attempt++ {
		n, _, err = socket.WriteMsgUDPAddrPort(data, control[:size], peer)
	}
	if err != nil && udpDroppedLocally(err) {
		return len(data), nil
	}
	return n, err
}

// gsoUnsupportedError reports a send the kernel couldn't segment: EIO comes
// from a device without checksum offload, which GSO needs.
func gsoUnsupportedError(err error) bool {
	return errors.Is(err, unix.EIO)
}
