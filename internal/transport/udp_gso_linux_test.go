//go:build linux

package transport

import (
	"bytes"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
)

// One GSO send arrives as separate datagrams of the segment size, the last
// shorter, with the bytes in order, marked or not.
func TestWriteGSOSegments(t *testing.T) {
	sender, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	if !gsoSupported(sender) {
		t.Skip("kernel without UDP_SEGMENT")
	}
	receiver, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	peer := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
	for _, marking := range []recovery.ECNMark{recovery.NotECT, recovery.ECT0} {
		const segment = 1000
		data := make([]byte, 3*segment+500)
		for i := range data {
			data[i] = byte(i * 7)
		}
		n, err := writeGSO(sender, data, segment, netip.AddrPortFrom(peer.Addr(), peer.Port()), marking)
		if err != nil || n != len(data) {
			t.Fatal(marking, n, err)
		}
		_ = receiver.SetReadDeadline(time.Now().Add(5 * time.Second))
		buffer := make([]byte, 2048)
		for i, want := range [][]byte{data[:1000], data[1000:2000], data[2000:3000], data[3000:]} {
			n, err := receiver.Read(buffer)
			if err != nil {
				t.Fatal(marking, i, err)
			}
			if !bytes.Equal(buffer[:n], want) {
				t.Fatal(marking, "datagram", i, "has", n, "bytes, want", len(want))
			}
		}
	}
}

// A segmented send from a wildcard socket leaves every segment from the
// chosen source address, not the kernel's route default.
func TestWriteGSOFromKeepsSource(t *testing.T) {
	sender, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero})
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	if !gsoSupported(sender) {
		t.Skip("kernel without UDP_SEGMENT")
	}
	receiver, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	peer := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
	source := netip.MustParseAddr("127.0.0.2")
	for _, marking := range []recovery.ECNMark{recovery.NotECT, recovery.ECT0} {
		const segment = 1000
		data := make([]byte, 3*segment+500)
		n, err := writeGSOFrom(sender, data, segment, peer, sourceAddress(source), marking)
		if err != nil || n != len(data) {
			t.Fatal(marking, n, err)
		}
		_ = receiver.SetReadDeadline(time.Now().Add(5 * time.Second))
		buffer := make([]byte, 2048)
		for i := range 4 {
			_, from, err := receiver.ReadFromUDPAddrPort(buffer)
			if err != nil {
				t.Fatal(marking, i, err)
			}
			if from.Addr() != source {
				t.Fatal(marking, "segment", i, "from", from, "want", source)
			}
		}
	}
}
