package transport

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// flightTypes lists each datagram's packet types, 0x80 for a short header.
func flightTypes(t *testing.T, flight [][]byte) string {
	t.Helper()
	out := ""
	for _, b := range flight {
		if out != "" {
			out += " | "
		}
		for i := 0; len(b) > 0; i++ {
			if i > 0 {
				out += "+"
			}
			if b[0]&0x80 == 0 {
				out += "1RTT"
				break
			}
			h, err := wire.ParseHeaderWithQUICBit(b, 0, true)
			if err != nil {
				t.Fatal(err)
			}
			out += map[wire.PacketType]string{wire.Initial: "I", wire.Handshake: "H", wire.ZeroRTT: "0RTT"}[h.Type]
			b = b[h.PacketLen:]
		}
	}
	return out
}

func deliver(t *testing.T, to *Conn, flight [][]byte, now time.Time) {
	t.Helper()
	for _, b := range flight {
		if err := to.HandleDatagram(b, now); err != nil {
			t.Fatal(err)
		}
	}
}

func TestHandshakePacketsShareDatagrams(t *testing.T) {
	for _, version := range []wire.Version{wire.Version1, wire.Version2} {
		t.Run(vName(version), func(t *testing.T) {
			client, server := testPair(t, version)
			now := time.Unix(100, 0)
			deliver(t, server, drain(t, client, now), now)
			flight := drain(t, server, now)
			if got := flightTypes(t, flight); got != "I | I+H+1RTT" {
				t.Fatal("server flight", got)
			}
			for _, b := range flight {
				if len(b) != 1200 {
					t.Fatal("datagram holding an Initial isn't full size", len(b))
				}
			}
			deliver(t, client, flight, now)
			flight = drain(t, client, now)
			if got := flightTypes(t, flight); got != "I+H+1RTT" || len(flight[0]) != 1200 {
				t.Fatal("client flight", got, len(flight[0]))
			}
			if !client.spaces[initialSpace].discarded {
				t.Fatal("client kept Initial keys after a Handshake packet")
			}
			if client.timer.Deadline().IsZero() {
				t.Fatal("no timer to send the client's Finished again")
			}
			deliver(t, server, flight, now)
			if !server.complete {
				t.Fatal("one client datagram did not finish the handshake")
			}
		})
	}
}

// The peer drops a datagram holding an Initial below 1200 bytes, whatever else
// shares it, so every size of what follows must be padded exactly.
func TestInitialPadsAroundFollowers(t *testing.T) {
	client, _ := testPair(t, wire.Version1)
	for payload := 1; payload < 200; payload++ {
		for size := payload + 60; size <= 1200; size++ {
			header, padded, err := client.padInitial(make([]byte, payload), 7, size)
			if err != nil {
				t.Fatal(err)
			}
			if got := len(header) + len(padded) + 16; got != size {
				t.Fatal("padded to", got, "want", size)
			}
		}
	}
}

// One marking covers a datagram, so a refused one is taken back from each of
// its packets.
func TestSharedDatagramECNRejection(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	server.config.enableECN = true
	deliver(t, server, drain(t, client, now), now)
	for {
		b, err := server.NextDatagram(now)
		if err != nil || b == nil {
			t.Fatal("no shared datagram", err)
		}
		if packetsIn(t, b) == 3 {
			break
		}
	}
	marked := func() (n uint64) {
		for space := recovery.Initial; space <= recovery.Application; space++ {
			n += server.recovery.ECNSent(space)[0]
		}
		return n
	}
	before := marked()
	if server.datagramECN != recovery.ECT0 || !server.datagramECNCommit.reject() {
		t.Fatal("marking not rolled back", server.datagramECN)
	}
	if got := marked(); got != before-3 {
		t.Fatal("marked packets", got, "want", before-3)
	}
}

// The client's Initial keys, and with them the Initial's marking, are gone once
// a Handshake packet shares its datagram. A refused marking must still leave
// the datagram free to go unmarked.
func TestClientSharedDatagramECNFallback(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	deliver(t, client, drain(t, server, now), now)
	client.config.enableECN = true
	b, err := client.NextDatagram(now)
	if err != nil || flightTypes(t, [][]byte{b}) != "I+H+1RTT" || client.datagramECN != recovery.ECT0 {
		t.Fatal("fixture", err, client.datagramECN)
	}
	out := &Outbound{Conn: client, Data: b, ECN: client.datagramECN, ecn: client.datagramECNCommit}
	var tried []recovery.ECNMark
	if _, err := writeWithECNFallback(out, func(m recovery.ECNMark) (int, error) {
		tried = append(tried, m)
		if m != recovery.NotECT {
			return 0, syscall.EINVAL
		}
		return len(b), nil
	}); err != nil || len(tried) != 2 || tried[1] != recovery.NotECT {
		t.Fatal("not sent unmarked", tried, err)
	}
	if client.recovery.ECNSent(recovery.Handshake) != [2]uint64{} || client.recovery.ECNSent(recovery.Application) != [2]uint64{} {
		t.Fatal("refused marking still counted")
	}
}

func TestFollowerDeclines(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	server.config.enableECN = true
	deliver(t, server, drain(t, client, now), now)
	server.recovery.EnableECN()
	// The Handshake packet would be marked, so it can't join one that isn't.
	if rest, _, err := server.followers(initialSpace, &follower{room: 1200, admitted: true, ecn: recovery.NotECT}, now); err != nil || rest != nil {
		t.Fatal("joined a datagram with another marking", len(rest), err)
	}
	if rest, _, err := server.followers(initialSpace, &follower{room: 1200, admitted: true, ecn: recovery.ECT0}, now); err != nil || rest == nil {
		t.Fatal("didn't join", err)
	}
	f := &follower{}
	if f.carries(wire.PathChallengeFrame{}) || f.carries(wire.PathResponseFrame{}) || !f.carries(wire.PingFrame{}) {
		t.Fatal("wrong frames may follow")
	}
}

// Without an Initial, a shared datagram stays at the minimum size, and isn't
// taken for an application packet that a rejected write can roll back.
func TestHandshakeLedDatagram(t *testing.T) {
	for _, size := range []int{100, 900} {
		client, server := testPair(t, wire.Version1, streamParameters())
		server.config.InitialPacketSize = 1400
		client.config.Parameters.MaxUDPPayloadSize = 1452
		now := time.Unix(100, 0)
		deliver(t, server, drain(t, client, now), now)
		drain(t, server, now)
		server.discard(initialSpace) // as if the client's Handshake packet came
		id, err := server.OpenStream(false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := server.WriteStream(id, make([]byte, size), true); err != nil {
			t.Fatal(err)
		}
		if err := server.QueueProbe(); err != nil { // the Handshake data again
			t.Fatal(err)
		}
		b, err := server.NextDatagram(now)
		if err != nil {
			t.Fatal(err)
		}
		want := "H+1RTT"
		if size == 900 {
			want = "H"
		}
		if got := flightTypes(t, [][]byte{b}); got != want || len(b) > minimumQUICMTU {
			t.Fatal(size, got, len(b))
		}
		if server.lastBaseApplication || server.lastBaseACK {
			t.Fatal("shared datagram taken for an application packet")
		}
	}
}

func TestHandshakeACKHasNoDelay(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	s := &server.spaces[initialSpace]
	payload, _, bundled, err := server.bundleACK(s, initialSpace, false, s.queue[0], s.queue[0].frame, now.Add(20*time.Millisecond))
	if err != nil || !bundled {
		t.Fatal("no ACK beside handshake data", err)
	}
	f, _, err := wire.ConsumeFrame(payload)
	if ack, ok := f.(wire.AckFrame); err != nil || !ok || ack.Delay != 0 {
		t.Fatal("ACK", f, err)
	}
}

// However many Initials a token's length makes of the ClientHello, a PTO sends
// two of them. A token leaving almost no room still works.
func TestHandshakePTOWithLongToken(t *testing.T) {
	for _, size := range []int{0, 300, 700, 900, 1000, 1080, 1100, 1110, 1115} {
		client, _ := testPair(t, wire.Version1)
		now := time.Unix(100, 0)
		drain(t, client, now)
		if err := client.HandleDatagram(retryPacket(t, client, []byte("retrycid"), bytes.Repeat([]byte{7}, max(size, 1))), now); err != nil {
			t.Fatal(size, err)
		}
		if got := client.recovery.RTT; got != recovery.NewHandshakeRTT() {
			t.Fatal("RTT after Retry", got)
		}
		for i := range 200 {
			b, err := client.NextDatagram(now.Add(time.Duration(i) * 50 * time.Millisecond / 10))
			if err != nil {
				t.Fatal("token of", size, err)
			}
			if b != nil && len(b) != 1200 {
				t.Fatal("token of", size, "made a datagram of", len(b))
			}
		}
		now = client.timer.Deadline()
		before := client.spaces[initialSpace].nextPN
		if len(client.spaces[initialSpace].queue) > 0 {
			continue // the window is full: the probe is all that may go
		}
		if err := client.HandleTimeout(now); err != nil {
			t.Fatal(err)
		}
		drain(t, client, now)
		if got := client.spaces[initialSpace].nextPN - before; got != 2 {
			t.Fatal("token of", size, "made a PTO send", got)
		}
	}
}

// A PTO sends the server's whole small flight again, not one packet of it.
func TestHandshakePTOResendsFlight(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	drain(t, server, now) // lost
	now = server.timer.Deadline()
	if err := server.HandleTimeout(now); err != nil {
		t.Fatal(err)
	}
	flight := drain(t, server, now)
	if len(flight) != 2 {
		t.Fatal("a PTO may send two datagrams, got", len(flight))
	}
	deliver(t, client, flight, now)
	if !client.complete {
		t.Fatal("client can't finish from the resent flight", flightTypes(t, flight))
	}
}

// Data for one datagram is sent in two, each enough by itself.
func TestHandshakePTORepeatsSharedDatagram(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	flight := drain(t, server, now)
	deliver(t, client, flight[:1], now)
	deliver(t, server, drain(t, client, now), now)
	now = server.timer.Deadline()
	if err := server.HandleTimeout(now); err != nil {
		t.Fatal(err)
	}
	flight = drain(t, server, now)
	if got := flightTypes(t, flight); got != "I+H | I+H" {
		t.Fatal("probes", got)
	}
	deliver(t, client, flight[1:], now)
	if !client.complete {
		t.Fatal("the second probe alone didn't finish the handshake")
	}
}

// With one piece of handshake data left, a PTO sends it in two datagrams, and
// an ACK for either ends both.
func TestHandshakePTORepeatsLastPiece(t *testing.T) {
	client, _ := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	drain(t, client, now)
	ack := func(pn uint64) {
		t.Helper()
		if err := client.handleAck(initialSpace, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}, now); err != nil {
			t.Fatal(err)
		}
	}
	ack(0)
	s := &client.spaces[initialSpace]
	for want := 2; want > 0; want-- {
		now = client.timer.Deadline()
		next := s.nextPN
		if err := client.HandleTimeout(now); err != nil {
			t.Fatal(err)
		}
		if got := len(drain(t, client, now)); got != 2 {
			t.Fatal("probe datagrams", got)
		}
		if s.sent.get(next) == nil || s.sent.get(next) != s.sent.get(next+1) {
			t.Fatal("the probes don't carry the same data")
		}
	}
	ack(s.nextPN - 2)
	if len(s.queue) != 0 || client.queuedBytes != 0 {
		t.Fatal("still queued after an ACK", len(s.queue), client.queuedBytes)
	}
}

// Both ends drop datagrams at random. Every handshake must finish within the
// default limits, and never wedge with nothing left to send.
func TestHandshakeOnLossyLink(t *testing.T) {
	const trials, loss, delay = 400, 0.15, 30 * time.Millisecond
	r := rand.New(rand.NewPCG(1, 2))
	slow := 0
	for trial := range trials {
		client, server := testPair(t, wire.Version1)
		type packet struct {
			to *Conn
			at time.Time
			b  []byte
		}
		start := time.Unix(100, 0)
		now := start
		var wire []packet
		for !client.confirmed {
			for _, pair := range [][2]*Conn{{client, server}, {server, client}} {
				for _, b := range drain(t, pair[0], now) {
					if r.Float64() >= loss {
						wire = append(wire, packet{pair[1], now.Add(delay), b})
					}
				}
			}
			next := time.Time{}
			if len(wire) > 0 {
				next = wire[0].at
			}
			for _, c := range []*Conn{client, server} {
				if at := c.RecoveryDeadline(); !at.IsZero() && (next.IsZero() || at.Before(next)) {
					next = at
				}
			}
			if next.IsZero() || next.Sub(start) > 10*time.Second {
				t.Fatal("trial", trial, "stalled after", now.Sub(start))
			}
			now = next
			for len(wire) > 0 && !wire[0].at.After(now) {
				if err := wire[0].to.HandleDatagram(wire[0].b, now); err != nil {
					t.Fatal(fmt.Sprint("trial ", trial, ": "), err)
				}
				wire = wire[1:]
			}
			for _, c := range []*Conn{client, server} {
				if at := c.RecoveryDeadline(); !at.IsZero() && !at.After(now) {
					if err := c.HandleTimeout(now); err != nil {
						t.Fatal(fmt.Sprint("trial ", trial, " after ", now.Sub(start), ": "), err)
					}
				}
			}
		}
		if now.Sub(start) > time.Second {
			slow++
		}
	}
	if slow > trials/20 {
		t.Fatal(slow, "of", trials, "handshakes took over a second")
	}
	t.Log(slow, "of", trials, "took over a second")
}
