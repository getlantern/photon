//go:build linux

package transport

import (
	"bytes"
	"encoding/binary"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// wantGRO turns UDP_GRO on for the test, whatever this host's kernel and settings say.
func wantGRO(t *testing.T, on bool) {
	t.Helper()
	if reason := loopbackMerges(); reason != "" {
		t.Skip("UDP_GRO can't be tested here: ", reason)
	}
	saved := groWanted
	groWanted = func() bool { return on }
	t.Cleanup(func() { groWanted = saved })
}

// loopbackMerges says why this host's loopback can't deliver a merged message,
// or "" if it can. It uses none of the code under test.
var loopbackMerges = sync.OnceValue(func() string {
	at := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	receiver, err := net.ListenUDP("udp4", at)
	if err != nil {
		return err.Error()
	}
	defer receiver.Close()
	sender, err := net.ListenUDP("udp4", at)
	if err != nil {
		return err.Error()
	}
	defer sender.Close()
	raw, err := receiver.SyscallConn()
	if err != nil {
		return err.Error()
	}
	_ = raw.Control(func(fd uintptr) { err = unix.SetsockoptInt(int(fd), unix.IPPROTO_UDP, unix.UDP_GRO, 1) })
	if err != nil {
		return "UDP_GRO: " + err.Error()
	}
	if _, _, err := sender.WriteMsgUDPAddrPort(make([]byte, 200), segmentOption(100), receiver.LocalAddr().(*net.UDPAddr).AddrPort()); err != nil {
		return "UDP_SEGMENT: " + err.Error()
	}
	_ = receiver.SetReadDeadline(time.Now().Add(time.Second))
	n, err := receiver.Read(make([]byte, 1000))
	if err != nil {
		return err.Error()
	}
	if n != 200 {
		return "loopback splits segmented sends"
	}
	return ""
})

// segmentOption is the control message that has the kernel split a send into
// datagrams of size bytes.
func segmentOption(size int) []byte {
	oob := make([]byte, unix.CmsgSpace(2))
	h := (*unix.Cmsghdr)(unsafe.Pointer(&oob[0]))
	h.Level, h.Type = unix.IPPROTO_UDP, unix.UDP_SEGMENT
	h.SetLen(unix.CmsgLen(2))
	binary.NativeEndian.PutUint16(oob[unix.CmsgLen(0):], uint16(size))
	return oob
}

// sendMerged writes datagrams of size bytes (the last may be shorter) with one
// UDP_SEGMENT send, which loopback delivers to a UDP_GRO socket as one message.
func sendMerged(t *testing.T, from *net.UDPConn, to netip.AddrPort, size int, datagrams ...[]byte) {
	t.Helper()
	if _, _, err := from.WriteMsgUDPAddrPort(bytes.Join(datagrams, nil), segmentOption(size), to); err != nil {
		t.Fatal(err)
	}
}

func filled(b byte, n int) []byte { return bytes.Repeat([]byte{b}, n) }

func groReaderFor(t *testing.T, socket *net.UDPConn) *batchReader {
	t.Helper()
	r := newBatchReader(socket)
	r.enableGRO()
	t.Cleanup(r.release)
	if !r.merges() {
		t.Fatal("UDP_GRO didn't turn on")
	}
	return r
}

func groOption(t *testing.T, socket *net.UDPConn) int {
	t.Helper()
	raw, err := socket.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var value int
	_ = raw.Control(func(fd uintptr) { value, err = unix.GetsockoptInt(int(fd), unix.IPPROTO_UDP, unix.UDP_GRO) })
	if err != nil {
		t.Fatal(err)
	}
	return value
}

// A merged message comes back as the datagrams sent, each whole and in its own
// buffer, the short last one included, and a lone datagram after it as itself.
func TestGROSplitsMergedDatagrams(t *testing.T) {
	wantGRO(t, true)
	for _, network := range []string{"udp4", "udp6"} {
		t.Run(network, func(t *testing.T) {
			loopback := map[string]net.IP{"udp4": net.IPv4(127, 0, 0, 1), "udp6": net.IPv6loopback}[network]
			var sockets [2]*net.UDPConn
			for i := range sockets {
				var err error
				if sockets[i], err = net.ListenUDP(network, &net.UDPAddr{IP: loopback}); err != nil {
					t.Skip("no ", network, " loopback: ", err)
				}
				defer sockets[i].Close()
			}
			receiver, sender := sockets[0], sockets[1]
			configureReceiveECN(receiver)
			r := groReaderFor(t, receiver)
			to := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
			want := [][]byte{filled(1, 1200), filled(2, 1200), filled(3, 1200), filled(4, 77)}
			sendMerged(t, sender, to, 1200, want...)
			lone := filled(5, 900)
			if _, err := sender.WriteToUDPAddrPort(lone, to); err != nil {
				t.Fatal(err)
			}
			buffers := map[*readBuffer]bool{}
			for i, w := range append(want, lone) {
				buffer, n, _, flags, peer, err := r.read()
				if err != nil {
					t.Fatal(err)
				}
				if buffer == nil || udpPayloadTruncated(flags) || !bytes.Equal(buffer[:n], w) {
					t.Fatal("datagram", i, "arrived with", n, "bytes, want", len(w))
				}
				if peer != sender.LocalAddr().(*net.UDPAddr).AddrPort() {
					t.Fatal("datagram", i, "sender", peer)
				}
				if buffers[buffer] {
					t.Fatal("datagram", i, "shares another's buffer")
				}
				buffers[buffer] = true
				if i == 0 && r.count != 2 && !r.gro.single { // the burst as one, then the lone one
					t.Fatal("fixture: the burst didn't arrive merged:", r.count, "messages")
				}
			}
			for buffer := range buffers {
				releaseReadBuffer(buffer)
			}
		})
	}
}

// Without recvmmsg, merged messages are still read whole and split.
func TestGROWithoutRecvmmsg(t *testing.T) {
	wantGRO(t, true)
	recvmmsgMissing = true
	t.Cleanup(func() { recvmmsgMissing = false })
	receiver, sender := batchTestSocket(t), batchTestSocket(t)
	r := groReaderFor(t, receiver)
	to := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
	for burst := range 2 {
		sendMerged(t, sender, to, 1300, filled(1, 1300), filled(2, 1300), filled(3, 50))
		for i, size := range []int{1300, 1300, 50} {
			buffer, n, _, _, _, err := r.read()
			if err != nil {
				t.Fatal(err)
			}
			if n != size || !bytes.Equal(buffer[:n], filled(byte(i+1), size)) {
				t.Fatal("burst", burst, "datagram", i, "arrived with", n, "bytes")
			}
			releaseReadBuffer(buffer)
		}
	}
	if !r.gro.single {
		t.Fatal("fixture: recvmmsg worked")
	}
}

// Datagrams queued before the reader turns UDP_GRO on are all delivered.
func TestGROKeepsDatagramsQueuedBeforeIt(t *testing.T) {
	wantGRO(t, true)
	receiver, sender := batchTestSocket(t), batchTestSocket(t)
	to := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
	for i := range 6 {
		if _, err := sender.WriteToUDPAddrPort(filled(byte(i), 100), to); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(20 * time.Millisecond)
	r := groReaderFor(t, receiver)
	for i := range 6 {
		buffer, n, _, _, _, err := r.read()
		if err != nil {
			t.Fatal(err)
		}
		if n != 100 || buffer[0] != byte(i) {
			t.Fatal("datagram", i, "is", buffer[0], "with", n, "bytes")
		}
		releaseReadBuffer(buffer)
	}
}

// groServer runs a socket reader over receiver and returns its queue's next
// datagram on each call.
func groServer(t *testing.T, receiver *net.UDPConn, borrowed bool) (*UDPServer, func() receivedUDP) {
	t.Helper()
	s := &UDPServer{stop: make(chan struct{}), done: make(chan struct{}), readerDone: make(chan struct{})}
	if borrowed {
		s.borrowedSocket = receiver
	}
	s.readers.Store(1)
	packets := newReceiveQueue(64)
	go s.readSocket(receiver, receiver.LocalAddr().(*net.UDPAddr).AddrPort(), packets)
	t.Cleanup(func() { close(s.stop); receiver.Close(); <-s.readerDone })
	return s, func() receivedUDP {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			if p, ok := packets.pop(); ok {
				return p
			}
			select {
			case <-packets.notify:
			case <-deadline:
				t.Fatal("nothing received")
			}
		}
	}
}

// awaitGRO waits for the reader goroutine to have configured its socket.
func awaitGRO(t *testing.T, socket *net.UDPConn) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); groOption(t, socket) != 1; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the reader didn't set UDP_GRO")
		}
	}
}

// On the QUIC path a datagram too large for a buffer is dropped, and only it:
// what follows arrives. Raw reception takes merged datagrams one by one, those
// above 2 KiB whole.
func TestGROOversizedAndRawDatagrams(t *testing.T) {
	wantGRO(t, true)
	receiver, sender := batchTestSocket(t), batchTestSocket(t)
	to := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
	s, next := groServer(t, receiver, false)
	awaitGRO(t, receiver)
	// Loopback's 64 KiB MTU takes segments above a readBuffer.
	sendMerged(t, sender, to, 3000, filled(1, 3000), filled(2, 3000), filled(3, 500))
	if p := next(); !bytes.Equal(p.data, filled(3, 500)) {
		t.Fatal("after two oversized datagrams came", len(p.data), "bytes")
	}
	s.largeReads.Store(true)
	// Twice: the reader was already waiting when raw reception came on, and
	// chooses how to read again only after the first burst.
	for burst := range 2 {
		want := [][]byte{filled(4, 3000), filled(5, 3000), filled(6, 500)}
		sendMerged(t, sender, to, 3000, want...)
		var got []receivedUDP
		for range want {
			got = append(got, next())
		}
		for i, p := range got {
			if !bytes.Equal(p.data, want[i]) {
				t.Fatal("burst", burst, "raw datagram", i, "arrived as", len(p.data), "bytes, want", len(want[i]))
			}
		}
	}
}

// Raw reception that starts partway through a merged message gets the rest of
// it as separate datagrams.
func TestGRORawReceptionMidMessage(t *testing.T) {
	wantGRO(t, true)
	receiver, sender := batchTestSocket(t), batchTestSocket(t)
	to := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
	s := &UDPServer{stop: make(chan struct{}), done: make(chan struct{}), readerDone: make(chan struct{})}
	s.readers.Store(1)
	packets := newReceiveQueue(1) // the reader waits on each datagram
	go s.readSocket(receiver, to, packets)
	t.Cleanup(func() { close(s.stop); receiver.Close(); <-s.readerDone })
	awaitGRO(t, receiver)
	sendMerged(t, sender, to, 800, filled(0, 800), filled(1, 800), filled(2, 800), filled(3, 800))
	for i := range 4 {
		<-packets.notify
		p, ok := packets.pop()
		if !ok || !bytes.Equal(p.data, filled(byte(i), 800)) {
			t.Fatal("datagram", i, ok, len(p.data))
		}
		s.largeReads.Store(true)
		releaseReadBuffer(p.buffer)
	}
}

// A reader holds no message buffers while it waits for data.
func TestGROReturnsBuffersBeforeParking(t *testing.T) {
	wantGRO(t, true)
	receiver, sender := batchTestSocket(t), batchTestSocket(t)
	r := groReaderFor(t, receiver)
	to := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
	if _, err := sender.WriteToUDPAddrPort(filled(1, 10), to); err != nil {
		t.Fatal(err)
	}
	buffer, _, _, _, _, err := r.read()
	if err != nil {
		t.Fatal(err)
	}
	releaseReadBuffer(buffer)
	if r.gro.bufs == nil {
		t.Fatal("fixture: a read left no buffers held")
	}
	parked := false
	if err := r.raw.Read(func(fd uintptr) bool {
		parked = !r.recvmmsg(fd)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if !parked || r.gro.bufs != nil {
		t.Fatal("parked", parked, "still holding buffers", r.gro.bufs != nil)
	}
	for i := range r.iovs {
		if r.iovs[i].Base != nil {
			t.Fatal("message", i, "still points into a returned buffer")
		}
	}
}

// UDP_GRO is never set on a socket the application lent, nor when it isn't
// wanted, and reads work as before.
func TestGROLeavesOtherSocketsAlone(t *testing.T) {
	for _, tc := range []struct {
		name             string
		wanted, borrowed bool
	}{{"lent", true, true}, {"not wanted", false, false}} {
		t.Run(tc.name, func(t *testing.T) {
			wantGRO(t, tc.wanted)
			receiver, sender := batchTestSocket(t), batchTestSocket(t)
			_, next := groServer(t, receiver, tc.borrowed)
			to := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
			sendMerged(t, sender, to, 700, filled(1, 700), filled(2, 700))
			for i := range 2 {
				if p := next(); !bytes.Equal(p.data, filled(byte(i+1), 700)) {
					t.Fatal("datagram", i, "arrived as", len(p.data), "bytes")
				}
			}
			if groOption(t, receiver) != 0 {
				t.Fatal("UDP_GRO is set")
			}
		})
	}
}

func TestGROSegmentSize(t *testing.T) {
	message := func(level, kind int32, value uint32) []byte {
		b := make([]byte, unix.CmsgSpace(4))
		h := (*unix.Cmsghdr)(unsafe.Pointer(&b[0]))
		h.Level, h.Type = level, kind
		h.SetLen(unix.CmsgLen(4))
		binary.NativeEndian.PutUint32(b[unix.CmsgLen(0):], value)
		return b
	}
	gro, tos := message(unix.IPPROTO_UDP, unix.UDP_GRO, 1200), message(unix.IPPROTO_IP, unix.IP_TOS, 3)
	for _, tc := range []struct {
		name string
		oob  []byte
		want int
	}{
		{"alone", gro, 1200},
		{"after another", append(bytes.Clone(tos), gro...), 1200},
		{"before another", append(bytes.Clone(gro), tos...), 1200},
		{"absent", tos, 0},
		{"none", nil, 0},
		{"cut short", gro[:len(gro)-8], 0},
	} {
		if got := groSegmentSize(tc.oob); got != tc.want {
			t.Errorf("%s: %d, want %d", tc.name, got, tc.want)
		}
	}
}
