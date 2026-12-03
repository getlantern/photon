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

func batchTestSocket(t *testing.T) *net.UDPConn {
	t.Helper()
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { socket.Close() })
	return socket
}

// Datagrams queued from several senders come back from one recvmmsg call,
// each with its own payload, sender and ECN marking.
func TestBatchReaderReturnsQueuedDatagrams(t *testing.T) {
	receiver := batchTestSocket(t)
	configureReceiveECN(receiver)
	to := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
	a, b := batchTestSocket(t), batchTestSocket(t)
	type sent struct {
		from    *net.UDPConn
		data    []byte
		marking recovery.ECNMark
		want    ECN
	}
	sends := []sent{
		{a, []byte("first from a"), recovery.ECT0, ECNECT0},
		{b, []byte("then b"), recovery.NotECT, ECNNotECT},
		{a, bytes.Repeat([]byte{7}, 1400), recovery.ECT1, ECNECT1},
	}
	for _, s := range sends {
		if _, err := writeECNDatagram(s.from, s.data, to, s.marking); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(20 * time.Millisecond) // all three queued before the first read
	r := newBatchReader(receiver)
	if r == nil {
		t.Fatal("no batch reader for a UDP socket")
	}
	defer r.release()
	for i, s := range sends {
		buffer, n, oob, flags, peer, err := r.read()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buffer[:n], s.data) {
			t.Fatal("datagram", i, "payload", n)
		}
		if peer != s.from.LocalAddr().(*net.UDPAddr).AddrPort() {
			t.Fatal("datagram", i, "sender", peer)
		}
		if got := receivedECN(oob, flags); got != s.want {
			t.Fatal("datagram", i, "marking", got, "want", s.want)
		}
		releaseReadBuffer(buffer)
		if i == 0 && r.count != len(sends) {
			t.Fatal("one call returned", r.count, "of", len(sends), "queued datagrams")
		}
	}
}

// Truncation is reported for the datagram it happened to, not its batch.
func TestBatchReaderReportsTruncationPerDatagram(t *testing.T) {
	receiver := batchTestSocket(t)
	to := receiver.LocalAddr().(*net.UDPAddr)
	sender := batchTestSocket(t)
	if _, err := sender.WriteToUDP(bytes.Repeat([]byte{1}, 3000), to); err != nil {
		t.Fatal(err)
	}
	if _, err := sender.WriteToUDP([]byte("fits"), to); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	r := newBatchReader(receiver)
	defer r.release()
	buffer, _, _, flags, _, err := r.read()
	if err != nil {
		t.Fatal(err)
	}
	releaseReadBuffer(buffer)
	if !udpPayloadTruncated(flags) {
		t.Fatal("an oversized datagram wasn't reported truncated")
	}
	buffer, n, _, flags, _, err := r.read()
	if err != nil {
		t.Fatal(err)
	}
	if udpPayloadTruncated(flags) || string(buffer[:n]) != "fits" {
		t.Fatal("the next datagram", udpPayloadTruncated(flags), string(buffer[:n]))
	}
	releaseReadBuffer(buffer)
}

// With nothing queued a read waits, without spinning, until a datagram
// arrives.
func TestBatchReaderWaitsForData(t *testing.T) {
	receiver := batchTestSocket(t)
	to := receiver.LocalAddr().(*net.UDPAddr)
	r := newBatchReader(receiver)
	defer r.release()
	got := make(chan netip.AddrPort, 1)
	go func() {
		buffer, _, _, _, peer, err := r.read()
		if err == nil {
			releaseReadBuffer(buffer)
		}
		got <- peer
	}()
	select {
	case <-got:
		t.Fatal("a read returned with nothing queued")
	case <-time.After(50 * time.Millisecond):
	}
	sender := batchTestSocket(t)
	if _, err := sender.WriteToUDP([]byte("late"), to); err != nil {
		t.Fatal(err)
	}
	select {
	case peer := <-got:
		if peer != sender.LocalAddr().(*net.UDPAddr).AddrPort() {
			t.Fatal("sender", peer)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a waiting read missed the datagram")
	}
}

// Reading in batches allocates nothing per datagram once its buffers are
// pooled.
func TestBatchReaderDoesNotAllocate(t *testing.T) {
	receiver := batchTestSocket(t)
	to := receiver.LocalAddr().(*net.UDPAddr)
	sender := batchTestSocket(t)
	r := newBatchReader(receiver)
	defer r.release()
	payload := []byte("steady")
	exchange := func() {
		if _, err := sender.WriteToUDP(payload, to); err != nil {
			t.Fatal(err)
		}
		buffer, _, _, _, _, err := r.read()
		if err != nil {
			t.Fatal(err)
		}
		releaseReadBuffer(buffer)
	}
	exchange()
	limit := 0.0
	if raceEnabled {
		limit = 1 // the race detector's sync.Pool drops Puts at random
	}
	if allocations := testing.AllocsPerRun(100, exchange); allocations > limit {
		t.Fatal("a batched read allocated", allocations)
	}
}

// Switching to raw reception while a batch still holds datagrams hands
// every one of them over, once, before the reader moves to its scratch
// array; a datagram too large for a pooled buffer then arrives whole.
func TestRawReceptionTakesOverAfterThePendingBatch(t *testing.T) {
	receiver := batchTestSocket(t)
	sender := batchTestSocket(t)
	to := receiver.LocalAddr().(*net.UDPAddr).AddrPort()
	// Queued before the reader starts, so its first recvmmsg takes them all.
	for i := range 4 {
		if _, err := sender.WriteToUDPAddrPort([]byte{byte(i), 1, 2, 3}, to); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	s := &UDPServer{stop: make(chan struct{}), done: make(chan struct{}), readerDone: make(chan struct{})}
	s.readers.Store(1)
	packets := newReceiveQueue(1) // one entry: the reader waits on each
	go s.readSocket(receiver, to, packets)
	defer close(s.stop)
	receive := func() receivedUDP {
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
				return receivedUDP{}
			}
		}
	}
	first := receive()
	s.largeReads.Store(true) // three datagrams still wait in the batch
	got := []byte{first.data[0]}
	releaseReadBuffer(first.buffer)
	for range 3 {
		p := receive()
		got = append(got, p.data[0])
		releaseReadBuffer(p.buffer)
	}
	if !bytes.Equal(got, []byte{0, 1, 2, 3}) {
		t.Fatal("pending datagrams handed over as", got)
	}
	large := bytes.Repeat([]byte{9}, 5000)
	if _, err := sender.WriteToUDPAddrPort(large, to); err != nil {
		t.Fatal(err)
	}
	if p := receive(); !bytes.Equal(p.data, large) {
		t.Fatal("a large datagram after the handover arrived as", len(p.data), "bytes")
	}
}
