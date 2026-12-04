//go:build linux || darwin

package transport

import (
	"encoding/binary"
	"net/netip"
	"testing"
	"unsafe"

	"github.com/getlantern/photon/internal/recovery"
	"golang.org/x/sys/unix"
)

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
	cases := []struct {
		dst      netip.Addr
		ifindex  uint32
		want     string
		outIndex uint32
	}{
		{netip.MustParseAddr("fe80::1"), 7, "fe80::1%7", 7},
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
