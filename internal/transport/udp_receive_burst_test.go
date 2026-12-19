package transport

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// The owner handles a burst of waiting datagrams before its next send pass,
// so one ACK covers the burst instead of one per pair of packets.
func TestUDPServerReceiveBurstSharesOneACK(t *testing.T) {
	testReceiveBurstFirstACK(t, numbersUpTo(6), false, 6)
}

// A settled connection's burst runs to maxReceiveBurst: the first ACK covers
// exactly the first 64 of 80 waiting datagrams.
func TestUDPServerReceiveBurstFull(t *testing.T) {
	testReceiveBurstFirstACK(t, numbersUpTo(80), true, maxReceiveBurst)
}

// A connection still acknowledging every second packet keeps the burst it
// had before larger ones: the first ACK covers the first 16.
func TestUDPServerReceiveBurstYoung(t *testing.T) {
	testReceiveBurstFirstACK(t, numbersUpTo(80), false, cappedBurst)
}

// Long headers weigh more: 8 of them (cheap here, junk on a client-only
// endpoint) count as 32, so of the 50 established datagrams queued behind
// them the burst takes 32 (enough to owe the settled connection's ACK at
// once), and the first ACK ends there, not at 50.
func TestUDPServerReceiveBurstWeighsLongHeaders(t *testing.T) {
	testReceiveBurstFirstACKAfter(t, 8, 0, numbersUpTo(50), true, maxReceiveBurst-8*longHeaderWeight)
}

// A young connection's cap counts datagrams, not weight: 4 long headers
// ahead of its packets leave it 12 of its 16, not none.
func TestUDPServerReceiveBurstCapCountsDatagrams(t *testing.T) {
	testReceiveBurstFirstACKAfter(t, 4, 0, numbersUpTo(30), false, cappedBurst-4)
}

// A control notice (Packet Too Big, for no path) takes no datagram of the
// cap: a young connection still gets all 16 after 4 of them.
func TestUDPServerReceiveBurstCapSkipsNotices(t *testing.T) {
	testReceiveBurstFirstACKAfter(t, 0, 4, numbersUpTo(30), false, cappedBurst)
}

func numbersUpTo(n uint64) []uint64 {
	out := make([]uint64, n)
	for i := range out {
		out[i] = uint64(i) + 1
	}
	return out
}

// A packet out of order owes its ACK at once: the burst ends after it, so
// the first ACK goes out without waiting for the rest of the burst.
func TestUDPServerReceiveBurstEndsOnGap(t *testing.T) {
	testReceiveBurstFirstACK(t, []uint64{1, 2, 4, 5, 6, 7}, false, 4)
}

// testReceiveBurstFirstACK queues datagrams with these packet numbers (past
// the connection's largest) behind a held owner, releases it, and checks the
// first ACK's largest acknowledged number. settled starts the connection past
// its first ackDecimationAfter packets.
func testReceiveBurstFirstACK(t *testing.T, numbers []uint64, settled bool, wantLargest uint64) {
	testReceiveBurstFirstACKAfter(t, 0, 0, numbers, settled, wantLargest)
}

// testReceiveBurstFirstACKAfter queues longJunk long-header datagrams for no
// connection, and notices Packet Too Big notices for no path, ahead of the
// packets.
func testReceiveBurstFirstACKAfter(t *testing.T, longJunk, notices int, numbers []uint64, settled bool, wantLargest uint64) {
	c, peer := testPair(t, wire.Version1)
	if settled {
		c.spaces[applicationSpace].elicitingReceived = ackDecimationAfter
	}
	drivePair(t, c, peer, false, false)
	ackNow(c)
	drain(t, c, time.Now())
	largest, _ := c.spaces[applicationSpace].received.Largest()
	sender, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	receiver, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := NewClientEndpoint(c, sender.LocalAddr().(*net.UDPAddr).AddrPort())
	if err != nil {
		receiver.Close()
		t.Fatal(err)
	}
	runtime, err := NewUDPServer(receiver, endpoint)
	if err != nil {
		receiver.Close()
		t.Fatal(err)
	}
	defer runtime.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// Hold the owner so the burst queues up behind it.
	entered, hold := make(chan struct{}), make(chan struct{})
	// Deferred after runtime.Close, so it runs first: a failure while the
	// owner is held must not leave Close waiting on it.
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	held := make(chan error, 1)
	go func() {
		_, err := runtime.invoke(ctx, func(*ServerEndpoint) error { close(entered); <-hold; return nil }, false)
		held <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	burst := len(numbers) + longJunk + notices
	for range notices {
		runtime.packets.push(receivedUDP{tooBig: &packetTooBig{}})
	}
	for range longJunk {
		junk := make([]byte, 1200)
		junk[0] = 0xc0 // a long header for no connection
		if _, err := sender.WriteToUDP(junk, receiver.LocalAddr().(*net.UDPAddr)); err != nil {
			t.Fatal(err)
		}
	}
	for _, i := range numbers {
		packet := makePeerPacket(t, peer, applicationSpace, largest+i, wire.PingFrame{})
		if _, err := sender.WriteToUDP(packet, receiver.LocalAddr().(*net.UDPAddr)); err != nil {
			t.Fatal(err)
		}
	}
	for runtime.packets.len() < burst {
		select {
		case <-ctx.Done():
			t.Fatal("burst not queued", runtime.packets.len(), ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	release()
	if err := <-held; err != nil {
		t.Fatal(err)
	}
	// The first ACK covers the burst up to where it ended.
	if err := sender.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 65535)
	for {
		n, _, err := sender.ReadFromUDP(buffer)
		if err != nil {
			t.Fatal("no ACK", err)
		}
		for _, f := range framesIn(t, peer, buffer[:n]) {
			ack, ok := f.(wire.AckFrame)
			if !ok {
				continue
			}
			if got := ack.Ranges[0]; got.Largest != largest+wantLargest {
				t.Fatalf("first ACK's largest is %d, want %d", got.Largest, largest+wantLargest)
			}
			if wantLargest == numbers[len(numbers)-1] && ack.Ranges[0].Smallest > largest+1 {
				t.Fatalf("first ACK covers %d..%d, want the whole burst", ack.Ranges[0].Smallest, ack.Ranges[0].Largest)
			}
			return
		}
	}
}
