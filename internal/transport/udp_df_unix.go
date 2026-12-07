//go:build linux || darwin

package transport

import (
	"fmt"
	"net"

	"golang.org/x/sys/unix"
)

// configureUDPSocket disables IP fragmentation before the runtime takes
// ownership or starts readers. Socket-option failures leave ownership unchanged.
// A native UDP socket, whose sends retry the errors queued ICMP leaves on it,
// also queues ICMP errors where the platform does (enableUDPErrorQueue).
func configureUDPSocket(socket socketController) error {
	_, native := socket.(*net.UDPConn)
	raw, err := socket.SyscallConn()
	if err != nil {
		return err
	}
	var optionErr error
	var prior errorQueueOptions
	err = raw.Control(func(fd uintptr) { prior, optionErr = disableUDPFragmentation(int(fd), native) })
	if err != nil {
		return err
	}
	if optionErr != nil {
		return fmt.Errorf("quic: disabling UDP fragmentation: %w", optionErr)
	}
	if udp, ok := socket.(*net.UDPConn); ok {
		rememberUDPErrorQueue(udp, prior)
	}
	return nil
}
func disableUDPFragmentation(fd int, errorQueue bool) (prior errorQueueOptions, err error) {
	address, err := unix.Getsockname(fd)
	if err != nil {
		return prior, err
	}
	switch address.(type) {
	case *unix.SockaddrInet4:
		if err := unix.SetsockoptInt(fd, unix.IPPROTO_IP, udpDFOption4, udpDFValue); err != nil {
			return prior, err
		}
		if errorQueue {
			prior = enableUDPErrorQueue(fd, true, false)
		}
		return prior, nil
	case *unix.SockaddrInet6:
		if err := unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, udpDFOption6, udpDFValue); err != nil {
			return prior, err
		}
		only6, err := unix.GetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_V6ONLY)
		if err != nil {
			return prior, err
		}
		if only6 == 0 && udpDFDualNeedsIPv4 {
			if err := unix.SetsockoptInt(fd, unix.IPPROTO_IP, udpDFOption4, udpDFValue); err != nil {
				return prior, err
			}
		}
		if errorQueue {
			prior = enableUDPErrorQueue(fd, only6 == 0, true)
		}
		return prior, nil
	default:
		return prior, fmt.Errorf("unexpected UDP socket family")
	}
}

const udpSupportsMTUDiscovery = true
