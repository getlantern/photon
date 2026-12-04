//go:build linux || darwin

package transport

import (
	"encoding/binary"
	"net"
	"net/netip"
	"testing"
	"time"
	"unsafe"

	"github.com/getlantern/photon/internal/recovery"
	"golang.org/x/sys/unix"
)

// loopbackInterface is the host's loopback interface.
func loopbackInterface(t *testing.T) net.Interface {
	t.Helper()
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, ifi := range interfaces {
		if ifi.Flags&net.FlagLoopback != 0 {
			return ifi
		}
	}
	t.Skip("no loopback interface")
	return net.Interface{}
}

// pktinfoControl builds a received packet-info control message.
func pktinfoControl(dst netip.Addr, ifindex uint32) []byte {
	control := make([]byte, unix.CmsgSpace(20))
	header := (*unix.Cmsghdr)(unsafe.Pointer(&control[0]))
	body := control[unix.CmsgLen(0):]
	if dst.Is4() {
		header.Level, header.Type = unix.IPPROTO_IP, unix.IP_PKTINFO
		header.SetLen(unix.CmsgLen(12))
		binary.NativeEndian.PutUint32(body, ifindex)
		a := dst.As4()
		copy(body[8:12], a[:])
		return control[:unix.CmsgSpace(12)]
	}
	header.Level, header.Type = unix.IPPROTO_IPV6, unix.IPV6_PKTINFO
	header.SetLen(unix.CmsgLen(20))
	a := dst.As16()
	copy(body, a[:])
	binary.NativeEndian.PutUint32(body[16:], ifindex)
	return control
}

// TestPacketSourceLinkLocalZone learns a link-local destination with its
// interface, and replies from it on that interface: without the zone, the
// address would name no particular link.
func TestPacketSourceLinkLocalZone(t *testing.T) {
	loopback := loopbackInterface(t)
	cases := []struct {
		dst      netip.Addr
		ifindex  uint32
		want     string
		outIndex uint32
	}{
		// The zone is the interface's name, as Go's UDP reads report a peer's,
		// so the learned address equals the same address read or dialed.
		{netip.MustParseAddr("fe80::1"), uint32(loopback.Index), "fe80::1%" + loopback.Name, uint32(loopback.Index)},
		// An index with no interface keeps its number.
		{netip.MustParseAddr("fe80::1"), 999999, "fe80::1%999999", 999999},
		{netip.MustParseAddr("2001:db8::1"), 7, "2001:db8::1", 0},
		{netip.MustParseAddr("127.0.0.2"), 3, "127.0.0.2", 0},
	}
	for _, tc := range cases {
		src, ok := receivedPacketSource(pktinfoControl(tc.dst, tc.ifindex))
		if !ok || src.addr.String() != tc.want {
			t.Fatalf("%v: learned %v %t, want %s", tc.dst, src.addr, ok, tc.want)
		}
		out := sourceAddress(src.addr)
		if out.ifindex != tc.outIndex {
			t.Fatalf("%v: reply interface %d, want %d", tc.dst, out.ifindex, tc.outIndex)
		}
		var control [96]byte
		n := encodeDatagramControl(control[:], netip.AddrPortFrom(src.addr, 443), out, recovery.NotECT)
		if n == 0 {
			t.Fatalf("%v: no source control message", tc.dst)
		}
		if !tc.dst.Is4() {
			back, ok := receivedPacketSource(control[:n])
			if !ok || back.addr.WithZone("") != tc.dst || back.ifindex != tc.outIndex {
				t.Fatalf("%v: encoded %v/%d", tc.dst, back.addr, back.ifindex)
			}
		}
	}
}

// TestLearnedZoneMatchesReadZone binds a socket to the loopback interface's
// link-local address and reads a datagram on it: the zone Go reports for
// the sender must equal the zone packet info gives the destination, or a
// learned address and the same address read elsewhere compare unequal.
func TestLearnedZoneMatchesReadZone(t *testing.T) {
	loopback := loopbackInterface(t)
	addresses, err := loopback.Addrs()
	if err != nil {
		t.Fatal(err)
	}
	var linkLocal netip.Addr
	for _, a := range addresses {
		if prefix, err := netip.ParsePrefix(a.String()); err == nil && prefix.Addr().Is6() && prefix.Addr().IsLinkLocalUnicast() {
			linkLocal = prefix.Addr().WithZone(loopback.Name)
		}
	}
	if !linkLocal.IsValid() {
		t.Skip("loopback has no link-local address")
	}
	socket, err := net.ListenUDP("udp6", net.UDPAddrFromAddrPort(netip.AddrPortFrom(linkLocal, 0)))
	if err != nil {
		t.Skipf("bind %v: %v", linkLocal, err)
	}
	defer socket.Close()
	if _, err := socket.WriteToUDPAddrPort([]byte{1}, socket.LocalAddr().(*net.UDPAddr).AddrPort()); err != nil {
		t.Fatal(err)
	}
	socket.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, from, err := socket.ReadFromUDPAddrPort(make([]byte, 16))
	if err != nil {
		t.Fatal(err)
	}
	learned, ok := receivedPacketSource(pktinfoControl(linkLocal.WithZone(""), uint32(loopback.Index)))
	if !ok || learned.addr != from.Addr() {
		t.Fatalf("learned %v, read %v", learned.addr, from.Addr())
	}
}
