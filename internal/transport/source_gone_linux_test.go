package transport

import (
	"errors"
	"net"
	"net/netip"
	"testing"

	"github.com/getlantern/photon/internal/recovery"
	"golang.org/x/sys/unix"
)

// Sends from an IPv6 address this host doesn't have fail as an unavailable
// address, however they are written, not as the EINVAL Linux reports, which
// would set off the ECN fallback. Any other EINVAL is left alone.
func TestSourceGone(t *testing.T) {
	socket, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6zero})
	if err != nil {
		t.Skip("no IPv6:", err)
	}
	defer socket.Close()
	peer := netip.AddrPortFrom(netip.IPv6Loopback(), 9)
	missing, present := packetSource{addr: netip.MustParseAddr("2001:db8::1")}, packetSource{addr: netip.IPv6Loopback()}
	if _, err := writeDatagramFrom(socket, []byte{1}, peer, present, recovery.NotECT); err != nil {
		t.Skip("no IPv6 loopback:", err)
	}
	for _, marking := range []recovery.ECNMark{recovery.NotECT, recovery.ECT0} {
		if _, err := writeDatagramFrom(socket, []byte{1}, peer, missing, marking); !errors.Is(err, unix.EADDRNOTAVAIL) || !networkGone(err) || unsupportedECNError(err) {
			t.Error("single, marking", marking, ":", err)
		}
		if _, err := writeGSOFrom(socket, make([]byte, 20), 10, peer, missing, marking); !errors.Is(err, unix.EADDRNOTAVAIL) {
			t.Error("batch, marking", marking, ":", err)
		}
	}
	for _, src := range []packetSource{present, {}} {
		if got := sourceGone(socket, unix.EINVAL, peer, src); got != unix.EINVAL {
			t.Error("source", src.addr, ":", got)
		}
	}
	if got := sourceGone(socket, unix.EPERM, peer, missing); got != unix.EPERM {
		t.Error("another error:", got)
	}
}

// Checking a send makes none.
func TestSourceGoneSendsNothing(t *testing.T) {
	for _, network := range []string{"udp4", "udp6"} {
		ip := net.IPv4(127, 0, 0, 1)
		if network == "udp6" {
			ip = net.IPv6loopback
		}
		to, err := net.ListenUDP(network, &net.UDPAddr{IP: ip})
		if err != nil {
			t.Log("skipping", network, err)
			continue
		}
		defer to.Close()
		from, err := net.ListenUDP(network, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer from.Close()
		peer := to.LocalAddr().(*net.UDPAddr).AddrPort()
		if got := sourceGone(from, unix.EINVAL, peer, packetSource{}); got != unix.EINVAL {
			t.Error(network, got)
		}
		// Only this one arrives.
		if _, err := from.WriteToUDPAddrPort([]byte("sent"), peer); err != nil {
			t.Fatal(err)
		}
		buffer := make([]byte, 10)
		if n, _, err := to.ReadFromUDPAddrPort(buffer); err != nil || string(buffer[:n]) != "sent" {
			t.Error(network, "received", buffer[:n], err)
		}
	}
}
