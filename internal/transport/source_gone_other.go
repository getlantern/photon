//go:build !linux

package transport

import (
	"net"
	"net/netip"
)

// sourceGone is for Linux: the others report a source address the host no
// longer has as EADDRNOTAVAIL.
func sourceGone(_ *net.UDPConn, err error, _ netip.AddrPort, _ packetSource) error { return err }
