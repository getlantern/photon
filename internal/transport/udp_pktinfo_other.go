//go:build !linux && !darwin

package transport

import (
	"errors"
	"net/netip"
)

const udpSupportsPacketInfo = false

type packetSource struct {
	addr    netip.Addr
	ifindex uint32
}

var packetSourceControlSpace = 0

func configureReceivePacketInfo(socketController) (bool, error) {
	return false, errors.New("quic: packet info unsupported on this platform")
}
func sourceAddress(local netip.Addr) packetSource      { return packetSource{addr: local} }
func receivedPacketSource([]byte) (packetSource, bool) { return packetSource{}, false }
func encodePacketSource([]byte, packetSource) int      { return 0 }
