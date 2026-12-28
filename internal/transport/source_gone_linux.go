package transport

import (
	"errors"
	"net"
	"net/netip"
	"os"

	"golang.org/x/sys/unix"
)

// msgProbe is the kernel's MSG_PROBE, which package unix lacks.
const msgProbe = 0x10

// sourceGone returns err, a failed send's from src to peer, or EADDRNOTAVAIL
// if the send failed because this host no longer has the source address. The
// kernel can report that as EINVAL (for an IPv6 source the packet names, and
// before Linux 5.4 for any IPv4 one), which also means a marking or a segment
// size it won't take and would set off their fallbacks. MSG_PROBE tells them
// apart: on the same socket, with the source but neither of those, it checks
// a send without making it. It costs a system call, but only after a failure.
func sourceGone(socket *net.UDPConn, err error, peer netip.AddrPort, src packetSource) error {
	if err == nil || !errors.Is(err, unix.EINVAL) {
		return err
	}
	raw, rawErr := socket.SyscallConn()
	if rawErr != nil {
		return err
	}
	var control [96]byte
	size := encodePacketSource(control[:], src)
	gone := false
	_ = raw.Control(func(fd uintptr) {
		domain, domainErr := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_DOMAIN)
		if domainErr != nil {
			return
		}
		var to unix.Sockaddr
		if domain == unix.AF_INET {
			if !peer.Addr().Unmap().Is4() {
				return
			}
			to = &unix.SockaddrInet4{Port: int(peer.Port()), Addr: peer.Addr().Unmap().As4()}
		} else {
			// As16 maps an IPv4 address, as a dual-stack socket needs.
			to6 := &unix.SockaddrInet6{Port: int(peer.Port()), Addr: peer.Addr().As16(), ZoneId: src.ifindex}
			if zone := peer.Addr().Zone(); zone != "" {
				if i, zoneErr := net.InterfaceByName(zone); zoneErr == nil {
					to6.ZoneId = uint32(i.Index)
				}
			}
			to = to6
		}
		_, probeErr := unix.SendmsgN(int(fd), []byte{0}, control[:size], to, msgProbe|unix.MSG_DONTWAIT)
		gone = probeErr == unix.EINVAL
	})
	if !gone {
		return err
	}
	return &net.OpError{Op: "write", Net: "udp", Source: socket.LocalAddr(), Addr: net.UDPAddrFromAddrPort(peer), Err: os.NewSyscallError("sendmsg", unix.EADDRNOTAVAIL)}
}
