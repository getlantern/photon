package transport

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"
	"unsafe"

	"github.com/getlantern/photon/internal/recovery"
	"golang.org/x/sys/unix"
)

// errQueueEntry builds the control message the kernel attaches to an
// error-queue read.
func errQueueEntry(level, typ int32, origin, icmpType, code uint8, info uint32) []byte {
	payload := make([]byte, unsafe.Sizeof(unix.SockExtendedErr{})+16)
	e := (*unix.SockExtendedErr)(unsafe.Pointer(&payload[0]))
	e.Errno, e.Origin, e.Type, e.Code, e.Info = uint32(unix.EMSGSIZE), origin, icmpType, code, info
	oob := make([]byte, unix.CmsgSpace(len(payload)))
	h := (*unix.Cmsghdr)(unsafe.Pointer(&oob[0]))
	h.Level, h.Type = level, typ
	h.SetLen(unix.CmsgLen(len(payload)))
	copy(oob[unix.CmsgLen(0):], payload)
	return oob
}

func TestParsePacketTooBig(t *testing.T) {
	quoted := []byte{0x40, 1, 2, 3, 4, 5, 6, 7, 8}
	v4 := &unix.SockaddrInet4{Port: 443, Addr: [4]byte{192, 0, 2, 2}}
	v6 := &unix.SockaddrInet6{Port: 443, Addr: netip.MustParseAddr("2001:db8::2").As16()}
	mapped := &unix.SockaddrInet6{Port: 443, Addr: netip.MustParseAddr("::ffff:192.0.2.2").As16()}
	for _, tc := range []struct {
		name  string
		oob   []byte
		from  unix.Sockaddr
		limit int // 0: not a usable Packet Too Big
		peer  string
	}{
		{"ICMP fragmentation needed", errQueueEntry(unix.IPPROTO_IP, unix.IP_RECVERR, unix.SO_EE_ORIGIN_ICMP, 3, 4, 1280), v4, 1252, "192.0.2.2:443"},
		{"ICMPv6 packet too big", errQueueEntry(unix.IPPROTO_IPV6, unix.IPV6_RECVERR, unix.SO_EE_ORIGIN_ICMP6, 2, 0, 1280), v6, 1232, "[2001:db8::2]:443"},
		{"IPv4 on a dual-stack socket", errQueueEntry(unix.IPPROTO_IPV6, unix.IPV6_RECVERR, unix.SO_EE_ORIGIN_ICMP, 3, 4, 1400), mapped, 1372, "192.0.2.2:443"},
		{"host unreachable carrying an MTU", errQueueEntry(unix.IPPROTO_IP, unix.IP_RECVERR, unix.SO_EE_ORIGIN_ICMP, 3, 1, 1280), v4, 0, ""},
		{"ICMPv6 destination unreachable carrying an MTU", errQueueEntry(unix.IPPROTO_IPV6, unix.IPV6_RECVERR, unix.SO_EE_ORIGIN_ICMP6, 1, 4, 1280), v6, 0, ""},
		{"port unreachable", errQueueEntry(unix.IPPROTO_IP, unix.IP_RECVERR, unix.SO_EE_ORIGIN_ICMP, 3, 3, 0), v4, 0, ""},
		{"local EMSGSIZE", errQueueEntry(unix.IPPROTO_IP, unix.IP_RECVERR, unix.SO_EE_ORIGIN_LOCAL, 0, 0, 1500), v4, 0, ""},
		{"MTU no larger than the headers", errQueueEntry(unix.IPPROTO_IP, unix.IP_RECVERR, unix.SO_EE_ORIGIN_ICMP, 3, 4, 28), v4, 0, ""},
		{"other control message", errQueueEntry(unix.IPPROTO_IP, unix.IP_TOS, unix.SO_EE_ORIGIN_ICMP, 3, 4, 1280), v4, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notice, ok := parsePacketTooBig(quoted, tc.oob, tc.from)
			if ok != (tc.limit != 0) {
				t.Fatalf("parsed = %v", ok)
			}
			if !ok {
				return
			}
			if notice.limit != tc.limit || notice.peer.String() != tc.peer || string(notice.quoted[:notice.n]) != string(quoted) {
				t.Fatalf("notice %+v", notice)
			}
		})
	}
}

// queuedICMPSocket is a configured loopback socket with an ICMP port
// unreachable left on it: a send to a closed port draws one, and with
// IP_RECVERR the kernel keeps it for the socket's next call.
func queuedICMPSocket(t *testing.T) *net.UDPConn {
	t.Helper()
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { socket.Close() })
	if err := configureUDPSocket(socket); err != nil {
		t.Fatal(err)
	}
	closed, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	gone := closed.LocalAddr().(*net.UDPAddr).AddrPort()
	closed.Close()
	if _, err := socket.WriteToUDPAddrPort([]byte{0x3f}, gone); err != nil {
		t.Fatal(err)
	}
	// The kernel answers on loopback at once; give it a moment anyway.
	for range 100 {
		if socketError(t, socket) != 0 {
			return socket
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("no ICMP error was left on the socket")
	return nil
}

// socketError reports whether the kernel holds an error for socket, left
// on it or queued, without taking it: poll's POLLERR, where a read of the
// error queue would consume both.
func socketError(t *testing.T, socket *net.UDPConn) int {
	t.Helper()
	raw, err := socket.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var pending int
	raw.Control(func(fd uintptr) {
		fds := []unix.PollFd{{Fd: int32(fd)}}
		if n, err := unix.Poll(fds, 0); err == nil && n == 1 && fds[0].Revents&unix.POLLERR != 0 {
			pending = 1
		}
	})
	return pending
}

// Every send path retries a failure ICMP left on the socket: it was about an
// earlier datagram, and this one hasn't gone. The retry also drains the queue.
func TestUDPWritesRetryQueuedICMPError(t *testing.T) {
	writers := []struct {
		name  string
		write func(socket *net.UDPConn, data []byte, peer netip.AddrPort) error
	}{
		{"writeDatagramTo", func(s *net.UDPConn, d []byte, p netip.AddrPort) error {
			return writeDatagramTo(s, d, p, packetSource{}, recovery.NotECT)
		}},
		{"writeDatagramFrom plain", func(s *net.UDPConn, d []byte, p netip.AddrPort) error {
			_, err := writeDatagramFrom(s, d, p, packetSource{}, recovery.NotECT)
			return err
		}},
		{"writeDatagramFrom ECN", func(s *net.UDPConn, d []byte, p netip.AddrPort) error {
			_, err := writeDatagramFrom(s, d, p, packetSource{}, recovery.ECT0)
			return err
		}},
		{"writeForeignDatagram", func(s *net.UDPConn, d []byte, p netip.AddrPort) error {
			_, err := writeForeignDatagram(s, d, p, recovery.NotECT)
			return err
		}},
		{"writeOutbound", func(s *net.UDPConn, d []byte, p netip.AddrPort) error {
			_, err := (&UDPServer{socket: s}).writeOutbound(&Outbound{Data: d, Peer: p})
			return err
		}},
		{"writeGSO", func(s *net.UDPConn, d []byte, p netip.AddrPort) error {
			if !gsoSupported(s) {
				return errors.ErrUnsupported
			}
			_, err := writeGSO(s, d, len(d), p, recovery.NotECT)
			return err
		}},
	}
	for _, w := range writers {
		t.Run(w.name, func(t *testing.T) {
			socket := queuedICMPSocket(t)
			live, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer live.Close()
			err = w.write(socket, []byte("after"), live.LocalAddr().(*net.UDPAddr).AddrPort())
			if errors.Is(err, errors.ErrUnsupported) {
				t.Skip("GSO unsupported")
			}
			if err != nil {
				t.Fatal("send failed with the queued error:", err)
			}
			live.SetReadDeadline(time.Now().Add(time.Second))
			var b [16]byte
			n, err := live.Read(b[:])
			if err != nil || string(b[:n]) != "after" {
				t.Fatal("datagram not delivered", n, err)
			}
			if socketError(t, socket) != 0 {
				t.Fatal("error queue left undrained")
			}
		})
	}
}

// A send to a closed port must not end the socket's reader: the kernel's
// port unreachable fails the reader's next call, and before IP_RECVERR's
// handling that failed the whole local socket.
func TestUDPServerSurvivesQueuedICMPError(t *testing.T) {
	s := testUDPServer(t)
	closed, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	gone := closed.LocalAddr()
	closed.Close()
	for range 3 {
		if _, err := s.WriteTo([]byte{0x3f, 1}, gone); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	sender, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	if _, err := sender.WriteToUDP([]byte{0x3f, 2}, s.socket.LocalAddr().(*net.UDPAddr)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var b [16]byte
	n, _, err := s.ReadNonQUICPacket(ctx, b[:])
	if err != nil || n != 2 || b[1] != 2 {
		t.Fatal("reader stopped after an ICMP error:", n, err)
	}
	if socketError(t, s.socket) != 0 {
		t.Fatal("error queue left undrained")
	}
}
