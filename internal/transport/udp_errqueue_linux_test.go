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
	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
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
	scoped := &unix.SockaddrInet6{Port: 443, Addr: netip.MustParseAddr("fe80::2").As16(), ZoneId: 1}
	for _, tc := range []struct {
		name  string
		oob   []byte
		from  unix.Sockaddr
		limit int // 0: not a usable Packet Too Big
		peer  string
	}{
		{"ICMP fragmentation needed", errQueueEntry(unix.IPPROTO_IP, unix.IP_RECVERR, unix.SO_EE_ORIGIN_ICMP, 3, 4, 1280), v4, 1252, "192.0.2.2:443"},
		{"ICMPv6 packet too big", errQueueEntry(unix.IPPROTO_IPV6, unix.IPV6_RECVERR, unix.SO_EE_ORIGIN_ICMP6, 2, 0, 1280), v6, 1232, "[2001:db8::2]:443"},
		{"scoped IPv6 keeps its zone, as the reader names it", errQueueEntry(unix.IPPROTO_IPV6, unix.IPV6_RECVERR, unix.SO_EE_ORIGIN_ICMP6, 2, 0, 1280), scoped, 1232, netip.AddrPortFrom(netip.MustParseAddr("fe80::2").WithZone(zoneName(1)), 443).String()},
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

// The parser takes the address the quoted datagram left from out of the
// entry's packet info, for a wildcard socket to tell its paths apart.
func TestParsePacketTooBigSource(t *testing.T) {
	info := make([]byte, unix.CmsgSpace(12))
	h := (*unix.Cmsghdr)(unsafe.Pointer(&info[0]))
	h.Level, h.Type = unix.IPPROTO_IP, unix.IP_PKTINFO
	h.SetLen(unix.CmsgLen(12))
	copy(info[unix.CmsgLen(0)+8:], []byte{192, 0, 2, 1})
	oob := append(info, errQueueEntry(unix.IPPROTO_IP, unix.IP_RECVERR, unix.SO_EE_ORIGIN_ICMP, 3, 4, 1280)...)
	from := &unix.SockaddrInet4{Port: 443, Addr: [4]byte{192, 0, 2, 2}}
	notice, ok := parsePacketTooBig([]byte{0x40, 1}, oob, from)
	if !ok || notice.source != netip.MustParseAddr("192.0.2.1") {
		t.Fatalf("source %v, parsed %v", notice.source, ok)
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
// A flood of ICMP about other datagrams must not fail a send: hundreds of
// queued port unreachables are drained in one go and the send goes.
func TestUDPWritesSurviveICMPFlood(t *testing.T) {
	socket := queuedICMPSocket(t)
	closed, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	gone := closed.LocalAddr().(*net.UDPAddr).AddrPort()
	closed.Close()
	for range 2000 {
		socket.WriteToUDPAddrPort([]byte{0x3f}, gone) // half fail on the last one's error
	}
	live, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	peer := live.LocalAddr().(*net.UDPAddr).AddrPort()
	if err := writeDatagramTo(socket, []byte("after"), peer, packetSource{}, recovery.NotECT); err != nil {
		t.Fatal("send failed under an ICMP flood:", err)
	}
	live.SetReadDeadline(time.Now().Add(time.Second))
	var b [16]byte
	if n, err := live.Read(b[:]); err != nil || string(b[:n]) != "after" {
		t.Fatal("datagram not delivered: the drain left errors queued", n, err)
	}
	if socketError(t, socket) != 0 {
		t.Fatal("error queue left undrained")
	}
}

// Retries that keep meeting ICMP errors count the datagram as sent; one
// whose drains found nothing failed on its own and reports it.
func TestDeferredSendSettle(t *testing.T) {
	flooded := deferredSend{retries: deferredWriteRetries + 1, icmp: true}
	if n, err := flooded.settle(0, 9, unix.ECONNREFUSED); n != 9 || err != nil {
		t.Fatal("flooded send not counted as sent", n, err)
	}
	quiet := deferredSend{retries: deferredWriteRetries + 1}
	if _, err := quiet.settle(0, 9, unix.ENETUNREACH); !errors.Is(err, unix.ENETUNREACH) {
		t.Fatal("the send's own failure was hidden")
	}
	early := deferredSend{retries: 1, icmp: true}
	if _, err := early.settle(0, 9, unix.EMSGSIZE); !errors.Is(err, unix.EMSGSIZE) {
		t.Fatal("a local EMSGSIZE was hidden")
	}
	var none deferredSend
	if n, err := none.settle(0, 9, unix.ENOBUFS); n != 9 || err != nil {
		t.Fatal("a full local queue's drop failed the send", n, err)
	}
	if _, err := none.settle(0, 9, unix.EINVAL); !errors.Is(err, unix.EINVAL) {
		t.Fatal("an unrelated error was hidden")
	}
}

// A socket the application passes in gets IP_RECVERR only while photon
// uses it.
func TestBorrowedSocketErrorQueueOff(t *testing.T) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	recverr := func() int {
		raw, _ := socket.SyscallConn()
		value := -1
		raw.Control(func(fd uintptr) { value, _ = unix.GetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_RECVERR) })
		return value
	}
	_, serverTLS := testTLS(t)
	codec, _ := token.NewRetryTokens([32]byte{3}, nil, time.Minute)
	endpoint, err := NewServerEndpoint(Config{Version: wire.Version1, TLS: serverTLS}, codec, 4)
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewUDPServerBorrowed(socket, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if recverr() != 1 {
		t.Fatal("IP_RECVERR not on while photon reads")
	}
	server.Close()
	if recverr() != 0 {
		t.Fatal("IP_RECVERR left on for the application")
	}
}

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
	// Non-QUIC capture starts with the first read, so a datagram sent
	// before it is dropped: send until one is read.
	var n int
	var b [16]byte
	for range 20 {
		if _, err := sender.WriteToUDP([]byte{0x3f, 2}, s.socket.LocalAddr().(*net.UDPAddr)); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		n, _, err = s.ReadNonQUICPacket(ctx, b[:])
		cancel()
		if err == nil {
			break
		}
	}
	if err != nil || n != 2 || b[1] != 2 {
		t.Fatal("reader stopped after an ICMP error:", n, err)
	}
	if socketError(t, s.socket) != 0 {
		t.Fatal("error queue left undrained")
	}
}

// A full receive buffer keeps the kernel from queueing an ICMP error
// (sock_queue_err_skb) but not from leaving it on the socket: the next send
// fails with it while the drain finds nothing. An ICMP-only errno is still
// another datagram's, so a send whose retries all meet one counts as sent.
func TestUnqueuedICMPErrorIsForeign(t *testing.T) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	if err := configureUDPSocket(socket); err != nil {
		t.Fatal(err)
	}
	if err := socket.SetReadBuffer(1); err != nil { // the kernel's minimum
		t.Fatal(err)
	}
	filler, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer filler.Close()
	for range 64 {
		filler.WriteTo(make([]byte, 1000), socket.LocalAddr())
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
	for i := 0; socketError(t, socket) == 0; i++ {
		if i == 100 {
			t.Fatal("no ICMP error was left on the socket")
		}
		time.Sleep(time.Millisecond)
	}
	_, err = socket.WriteToUDPAddrPort([]byte{0x3f}, filler.LocalAddr().(*net.UDPAddr).AddrPort())
	if !errors.Is(err, unix.ECONNREFUSED) {
		t.Fatal("send did not fail with the unqueued ICMP error:", err)
	}
	if found := drainUDPErrorQueue(socket); found.icmp {
		t.Fatal("the ICMP error was queued; the receive buffer was not full")
	}

	var d deferredSend
	for d.again(socket, unix.ECONNREFUSED) {
	}
	if n, err := d.settle(0, 9, unix.ECONNREFUSED); n != 9 || err != nil {
		t.Fatal("ICMP-only errno with nothing queued failed the send:", n, err)
	}
}

// Only the last failure decides, and only an ICMP error with the failure's
// own errno makes it ICMP's: the kernel fails a call with the latest ICMP's
// errno. A routing error with only other ICMP queued is the send's own.
func TestDeferredSendLastFailureDecides(t *testing.T) {
	socket := queuedICMPSocket(t) // a port unreachable: ECONNREFUSED
	var d deferredSend
	if !d.again(socket, unix.ENETUNREACH) || d.icmp {
		t.Fatal("another errno's ICMP made a routing error ICMP's")
	}
	var unreachable errnoSet
	unreachable.add(uint32(unix.EHOSTUNREACH))
	d = deferredSend{}
	if !d.after(drained{icmp: true, errnos: unreachable}, unix.EHOSTUNREACH) || !d.icmp {
		t.Fatal("ICMP with the failure's errno was not taken as its cause")
	}
	for d.after(drained{}, unix.ENETUNREACH) {
	}
	if _, err := d.settle(0, 9, unix.ENETUNREACH); !errors.Is(err, unix.ENETUNREACH) {
		t.Fatal("an earlier drain's ICMP hid the send's own routing error")
	}
	d = deferredSend{}
	for d.after(drained{icmp: true, errnos: unreachable}, unix.EHOSTUNREACH) {
	}
	if n, err := d.settle(0, 9, unix.EHOSTUNREACH); n != 9 || err != nil {
		t.Fatal("a flood of host unreachables failed the send:", n, err)
	}
}

// Packet info on an error-queue entry names the address the quoted
// datagram left from, which tells a wildcard socket's paths apart.
func TestErrorQueuePacketInfoNamesSource(t *testing.T) {
	for _, tc := range []struct{ network, wildcard, to string }{
		{"udp4", "0.0.0.0", "127.0.0.1"},
		{"udp6", "::", "::1"},
		{"udp", "::", "127.0.0.1"},
	} {
		t.Run(tc.network+"/"+tc.to, func(t *testing.T) {
			socket, err := net.ListenUDP(tc.network, &net.UDPAddr{IP: net.ParseIP(tc.wildcard)})
			if err != nil {
				t.Skip(err)
			}
			defer socket.Close()
			if err := configureUDPSocket(socket); err != nil {
				t.Fatal(err)
			}
			if _, err := configureReceivePacketInfo(socket); err != nil {
				t.Fatal(err)
			}
			to := netip.MustParseAddr(tc.to)
			closed, err := net.ListenUDP("udp", &net.UDPAddr{IP: to.AsSlice()})
			if err != nil {
				t.Skip(err)
			}
			gone := netip.AddrPortFrom(to, uint16(closed.LocalAddr().(*net.UDPAddr).Port))
			closed.Close()
			if _, err := socket.WriteToUDPAddrPort([]byte{0x3f}, gone); err != nil {
				t.Fatal(err)
			}
			raw, _ := socket.SyscallConn()
			var src packetSource
			var ok bool
			for range 100 {
				raw.Control(func(fd uintptr) {
					var data [8]byte
					var oob [256]byte
					if _, oobn, _, _, err := unix.Recvmsg(int(fd), data[:], oob[:], unix.MSG_ERRQUEUE|unix.MSG_DONTWAIT); err == nil {
						src, ok = receivedPacketSource(oob[:oobn])
					}
				})
				if ok {
					break
				}
				time.Sleep(time.Millisecond)
			}
			if !ok || src.addr != to {
				t.Fatalf("source %v %v, want %v", src.addr, ok, to)
			}
		})
	}
}

// Handing a socket back clears the error ICMP left on it, which turning
// IP_RECVERR off doesn't, and keeps the option on if the application had it.
func TestDisableUDPErrorQueueHandsBackClean(t *testing.T) {
	socket := queuedICMPSocket(t)
	disableUDPErrorQueue(socket)
	if socketError(t, socket) != 0 {
		t.Fatal("ICMP's error left on the handed-back socket")
	}

	mine, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer mine.Close()
	raw, _ := mine.SyscallConn()
	option := func() (v int) {
		raw.Control(func(fd uintptr) { v, _ = unix.GetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_RECVERR) })
		return v
	}
	raw.Control(func(fd uintptr) { unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_RECVERR, 1) })
	if err := configureUDPSocket(mine); err != nil {
		t.Fatal(err)
	}
	closed, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	gone := closed.LocalAddr().(*net.UDPAddr).AddrPort()
	closed.Close()
	for range 3 {
		mine.WriteToUDPAddrPort([]byte{0x3f}, gone)
	}
	for i := 0; socketError(t, mine) == 0; i++ {
		if i == 100 {
			t.Fatal("no ICMP error was queued")
		}
		time.Sleep(time.Millisecond)
	}
	disableUDPErrorQueue(mine)
	if option() != 1 {
		t.Fatal("the application's own IP_RECVERR was turned off")
	}
	if socketError(t, mine) != 0 {
		t.Fatal("photon's queued errors were handed back with the application's IP_RECVERR")
	}
}

// A receive never fails with an ICMP errno itself, so the reader reads on
// past every one, however often it recurs with nothing queued: spoofed ICMP
// against a full receive buffer must not end the socket.
func TestReaderSkipsEveryICMPError(t *testing.T) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	for _, errno := range []unix.Errno{unix.EHOSTUNREACH, unix.ENETUNREACH, unix.EACCES, unix.ECONNREFUSED, unix.EMSGSIZE} {
		for range 100 {
			if !icmpReadError(socket, errno) {
				t.Fatal("reader stopped on", errno)
			}
		}
	}
	if icmpReadError(socket, unix.EBADF) || icmpReadError(socket, nil) {
		t.Fatal("reader skipped an error that isn't ICMP's")
	}
}

// A socket configured once per shard keeps the application's value from the
// first configuration, not photon's own from the later ones, and a start
// that fails hands the socket back.
func TestUDPErrorQueuePriorFirstWins(t *testing.T) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	raw, _ := socket.SyscallConn()
	option := func() (v int) {
		raw.Control(func(fd uintptr) { v, _ = unix.GetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_RECVERR) })
		return v
	}
	for range 3 {
		if err := configureUDPSocket(socket); err != nil {
			t.Fatal(err)
		}
	}
	disableUDPErrorQueue(socket)
	if option() != 0 {
		t.Fatal("photon's own IP_RECVERR was kept as the application's")
	}

	_, serverTLS := testTLS(t)
	codec, _ := token.NewRetryTokens([32]byte{3}, nil, time.Minute)
	endpoint, err := NewServerEndpoint(Config{Version: wire.Version1, TLS: serverTLS}, codec, 4)
	if err != nil {
		t.Fatal(err)
	}
	endpoint.config.PreferredAddresses = []netip.AddrPort{netip.MustParseAddrPort("192.0.2.1:443")} // fails after configuring the socket
	if _, err := buildPacketServer([]net.PacketConn{socket}, endpoint, true); err == nil {
		t.Fatal("started without the preferred address's socket")
	}
	if option() != 0 {
		t.Fatal("a failed start left IP_RECVERR on")
	}
	if _, ok := udpErrorQueuePrior.Load(socket); ok {
		t.Fatal("a failed start kept the socket's entry")
	}
}

// A socket refused because the endpoint has no room is handed back as it was.
func TestRefusedSocketUntouched(t *testing.T) {
	listen := func() *net.UDPConn {
		s, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ss, cs := listen(), listen()
	_, _, cr, _ := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{ss}, cs, ss.LocalAddr().(*net.UDPAddr).AddrPort())
	for range maxSockets - 1 {
		if err := cr.addSocket(ctx, listen()); err != nil {
			t.Fatal(err)
		}
	}
	refused := listen()
	if err := cr.addSocket(ctx, refused); !errors.Is(err, errSocketLimit) {
		t.Fatal("not refused:", err)
	}
	if _, ok := udpErrorQueuePrior.Load(refused); ok {
		t.Fatal("kept the refused socket's entry")
	}
	raw, err := refused.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Control(func(fd uintptr) {
		if v, err := unix.GetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_RECVERR); err != nil || v != 0 {
			t.Errorf("IP_RECVERR is %d, %v", v, err)
		}
	}); err != nil {
		t.Fatal(err)
	}
}

// The reader checks every receive's error, so a receive that succeeded
// costs no allocation there.
func TestICMPReadErrorFreeOnSuccess(t *testing.T) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	if n := testing.AllocsPerRun(100, func() { icmpReadError(socket, nil) }); n != 0 {
		t.Fatalf("%v allocations per successful receive", n)
	}
}
