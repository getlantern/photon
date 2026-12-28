package transport

import (
	"errors"
	"net"
	"net/netip"

	"golang.org/x/sys/unix"
)

// sourceGone returns err, a failed send's, or EADDRNOTAVAIL if the send failed
// because this host no longer has src's address. For IPv6 the kernel reports
// that as EINVAL, which also means a marking or a segment size it won't take
// and would set off their fallbacks. Whether a socket can still be bound to
// the address tells them apart. It costs system calls, but only after a
// failure.
func sourceGone(err error, src packetSource) error {
	if !errors.Is(err, unix.EINVAL) || !src.addr.Is6() || src.addr.Is4In6() || src.addr.IsLinkLocalUnicast() {
		return err
	}
	fd, socketErr := unix.Socket(unix.AF_INET6, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if socketErr != nil {
		return err
	}
	defer unix.Close(fd)
	if unix.Bind(fd, &unix.SockaddrInet6{Addr: src.addr.As16()}) != unix.EADDRNOTAVAIL {
		return err
	}
	return &net.OpError{Op: "write", Net: "udp", Source: net.UDPAddrFromAddrPort(netip.AddrPortFrom(src.addr, 0)), Err: unix.EADDRNOTAVAIL}
}
