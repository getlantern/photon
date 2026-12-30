package transport

import (
	"fmt"
	"math/rand/v2"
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
	for payload := minimumPaddedPayload; payload < 200; payload++ {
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
