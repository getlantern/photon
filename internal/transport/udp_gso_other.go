//go:build !linux

package transport

import (
	"errors"
	"net"
	"net/netip"

	"github.com/getlantern/photon/internal/recovery"
)

const maxGSOSegments = 64

func gsoSupported(*net.UDPConn) bool { return false }

func writeGSO(*net.UDPConn, []byte, int, netip.AddrPort, recovery.ECNMark) (int, error) {
	return 0, errors.New("quic: segmentation offload unsupported on this platform")
}

func writeGSOFrom(*net.UDPConn, []byte, int, netip.AddrPort, packetSource, recovery.ECNMark) (int, error) {
	return 0, errors.New("quic: segmentation offload unsupported on this platform")
}

func gsoUnsupportedError(error) bool { return false }
