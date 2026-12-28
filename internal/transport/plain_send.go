package transport

import (
	"net"
	"net/netip"
)

// writePlainDatagram writes one datagram with neither marking nor source,
// retried only past errors ICMP about other datagrams left on the socket
// (deferredSend).
func writePlainDatagram(socket *net.UDPConn, data []byte, peer netip.AddrPort) (int, error) {
	var d deferredSend
	n, err := socket.WriteToUDPAddrPort(data, peer)
	for err != nil && d.again(socket, err) {
		n, err = socket.WriteToUDPAddrPort(data, peer)
	}
	return d.settle(n, len(data), sourceGone(socket, err, peer, packetSource{}))
}
