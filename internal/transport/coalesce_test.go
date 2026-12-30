package transport

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"strings"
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
	if !unsupportedECNError(syscall.EINVAL) {
		t.Skip("no marking to refuse here")
	}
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
	for _, size := range []int{100, 750} {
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
		if size == 750 {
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
	payload, _, bundled, err := server.bundleACK(s, initialSpace, false, s.queue[0], s.queue[0].frame, minimumQUICMTU, now.Add(20*time.Millisecond))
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
		if err := client.HandleTimeout(now); err != nil {
			t.Fatal(err)
		}
		drain(t, client, now)
		if got := client.spaces[initialSpace].nextPN - before; got != 2 {
			t.Fatal("token of", size, "made a PTO send", got)
		}
	}
}

// The peer may switch to a longer connection ID after a Retry, while pieces cut
// for the shorter one are still to be sent again.
func TestRetryLeavesRoomForLongerCID(t *testing.T) {
	now := time.Unix(100, 0)
	var client *Conn
	for _, size := range []int{100, 1050, 1080, 1100, 1116} {
		client, _ = testPair(t, wire.Version1)
		drain(t, client, now)
		if err := client.HandleDatagram(retryPacket(t, client, []byte("four"), bytes.Repeat([]byte{7}, size)), now); err != nil {
			t.Fatal(err)
		}
		// What of the ClientHello is queued or sent, by offset.
		s := &client.spaces[initialSpace]
		hello := func() map[uint64]byte {
			data := map[uint64]byte{}
			add := func(item *sendItem) {
				if f, ok := item.frame.(wire.CryptoFrame); ok && !item.acked {
					for i, b := range f.Data {
						data[f.Offset+uint64(i)] = b
					}
				}
			}
			for _, item := range s.queue {
				add(item)
			}
			for _, item := range s.sent.all() {
				add(item)
			}
			return data
		}
		want := hello()
		if b, err := client.NextDatagram(now); err != nil || b == nil {
			t.Fatal(err)
		}
		client.peerCID = bytes.Repeat([]byte{9}, 20)
		at := now
		for range 5 { // the queued pieces, then ones already sent
			drain(t, client, at)
			at = client.RecoveryDeadline()
			if err := client.HandleTimeout(at); err != nil {
				t.Fatal("token of", size, err)
			}
		}
		if !maps.Equal(hello(), want) {
			t.Fatal("token of", size, "lost some of the ClientHello")
		}
		client.discard(initialSpace)
		if client.queuedBytes != 0 {
			t.Fatal("token of", size, "leaves", client.queuedBytes, "bytes charged")
		}
	}
	client.retryToken = client.retryToken[:100]

	client.config.LocalCID = client.peerCID
	header, err := client.makeHeader(initialSpace, 0, 1100)
	if err != nil {
		t.Fatal(err)
	}
	chunk, err := client.cryptoChunk(initialSpace)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := wire.CryptoFrame{Offset: wire.MaxVarint - 2000, Data: make([]byte, chunk)}.Append(nil)
	if size := len(header) + len(frame) + ackAllowance + 16; err != nil || size > minimumQUICMTU {
		t.Fatal("largest packet", size, err)
	}
}

// A handshake space may be discarded while a write is pending. If the marking is
// then refused, the datagram still goes unmarked.
func TestDiscardedSpaceECNRejection(t *testing.T) {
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
	before := server.recovery.ECNSent(recovery.Application)[0]
	server.discard(handshakeSpace)
	if server.datagramECN != recovery.ECT0 || !server.datagramECNCommit.reject() {
		t.Fatal("the datagram can't go unmarked")
	}
	if got := server.recovery.ECNSent(recovery.Application)[0]; got != before-1 {
		t.Fatal("marked application packets", got, "want", before-1)
	}
}

// Whether data shares a datagram depends on the ACK that goes with it.
func TestHandshakePacketSizeCountsOwedACK(t *testing.T) {
	client, _ := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	s := &client.spaces[initialSpace]
	item := &sendItem{frame: wire.CryptoFrame{Data: make([]byte, 1100)}}
	without := client.handshakePacketSize(initialSpace, item, minimumQUICMTU)
	for i := range 100 { // each a range of its own, at last too many to fit
		if _, err := s.received.Record(uint64(2*i), now); err != nil {
			t.Fatal(err)
		}
		s.ackPending = true
		got := client.handshakePacketSize(initialSpace, item, minimumQUICMTU)
		payload, _, bundled, err := client.bundleACK(s, initialSpace, false, item, item.frame, minimumQUICMTU, now)
		if err != nil {
			t.Fatal(err)
		}
		header, err := client.makeHeader(initialSpace, s.nextPN, len(payload)+16)
		if want := len(header) + len(payload) + 16; err != nil || got != want || bundled && got == without {
			t.Fatal("ranges", i+1, "size", got, "want", want, err)
		}
	}
}

// An ACK of many ranges can keep an Initial and a Handshake packet apart. With
// credit for one datagram, that must not cost the Handshake probe its place.
func TestHandshakePTOWithFragmentedACK(t *testing.T) {
	for ranges, want := range map[int]string{1: "I+H", 60: "H | H"} {
		client, server := testPair(t, wire.Version1)
		now := time.Unix(100, 0)
		deliver(t, server, drain(t, client, now), now)
		server.budget = Amplification{credit: 100000}
		drain(t, server, now)
		server.spaces[applicationSpace].clearACK()
		for space := range 2 {
			s := &server.spaces[space]
			s.sent, s.queue = sentItems{}, nil
			if err := server.enqueue(space, wire.CryptoFrame{Data: make([]byte, 520)}, 520); err != nil {
				t.Fatal(err)
			}
		}
		s := &server.spaces[initialSpace]
		for i := range ranges {
			if _, err := s.received.Record(uint64(2*i), now); err != nil {
				t.Fatal(err)
			}
		}
		s.ackPending = true
		server.budget = Amplification{credit: 1200}
		if err := server.addHandshakeProbe(handshakeSpace); err != nil {
			t.Fatal(err)
		}
		if got := flightTypes(t, drain(t, server, now)); got != want {
			t.Fatal("ACK of", ranges, "ranges sent", got, "want", want)
		}
	}
}

// A Handshake PTO with credit for one datagram spends it on the Handshake
// packet, not on an Initial in front of it.
func TestHandshakePTOKeepsCreditForItsProbe(t *testing.T) {
	for _, datagrams := range []int{1, 2} {
		client, server := testPair(t, wire.Version1)
		now := time.Unix(100, 0)
		deliver(t, server, drain(t, client, now), now)
		drain(t, server, now)
		item := func(space int) *sendItem {
			for _, item := range server.spaces[space].sent.all() {
				if _, ok := item.frame.(wire.CryptoFrame); ok {
					return item
				}
			}
			t.Fatal("no handshake data sent")
			return nil
		}
		// Too large to share a datagram.
		h := item(handshakeSpace)
		h.frame = wire.CryptoFrame{Data: make([]byte, 1100)}
		h.queued = true
		server.spaces[handshakeSpace].appendQueue(h)
		server.budget = Amplification{credit: 1200 * uint64(datagrams)}
		if err := server.addHandshakeProbe(handshakeSpace); err != nil {
			t.Fatal(err)
		}
		want := "H"
		if datagrams == 2 {
			want = "I | H"
		}
		if got := flightTypes(t, drain(t, server, now)); got != want {
			t.Fatal("credit for", datagrams, "sent", got)
		}
	}
}

// A client that has Handshake keys but nothing to send with them adds a PING:
// only a Handshake packet proves its address to the server.
func TestClientPTOProvesAddress(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	for _, b := range drainPackets(t, server, now) {
		h, err := client.parseHeader(b)
		if err != nil {
			t.Fatal(err)
		}
		// The acknowledgment of the ClientHello is lost with the rest.
		if h.Type == wire.Initial {
			deliver(t, client, [][]byte{b}, now)
		}
	}
	if client.writeKeys(handshakeSpace) == nil || client.spaces[handshakeSpace].sentAny {
		t.Fatal("fixture")
	}
	// Even with the window full, and with both pieces of the ClientHello to
	// send, the PTO's two datagrams each carry one.
	s := &client.spaces[initialSpace]
	s.clearACK()
	for range 2 {
		if err := client.enqueue(initialSpace, wire.CryptoFrame{Data: make([]byte, 100)}, 100); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.addHandshakeProbe(initialSpace); err != nil {
		t.Fatal(err)
	}
	client.recovery.BytesInFlight = 1 << 30
	if got := flightTypes(t, drain(t, client, now)); got != "I+H | H" {
		t.Fatal("probes", got)
	}
	if client.probing(initialSpace) || client.probing(handshakeSpace) {
		t.Fatal("a third datagram would be exempt")
	}
}

// Credit for a 1200-byte datagram is enough for an Initial, whatever the
// configured size.
func TestInitialShrinksToCredit(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	server.config.InitialPacketSize = 1280
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	server.peerParams.MaxUDPPayloadSize = 1452
	server.budget = Amplification{credit: 1220}
	b, err := server.NextDatagram(now)
	if err != nil || len(b) != 1200 {
		t.Fatal("datagram of", len(b), err)
	}
}

// Closing after a Retry whose token nearly fills the packet still sends a
// whole CONNECTION_CLOSE, without its reason if there is no room for that.
func TestCloseWithLongToken(t *testing.T) {
	for _, size := range []int{1, 300, 700, 1000, 1080, 1100, 1110, 1130, 1140, 1154} {
		client, _ := testPair(t, wire.Version1)
		client.config.InitialPacketSize = 1280
		now := time.Unix(100, 0)
		drain(t, client, now)
		if err := client.HandleDatagram(retryPacket(t, client, []byte("retrycid"), bytes.Repeat([]byte{7}, size)), now); err != nil {
			t.Fatal(size, err)
		}
		keys, pn := client.initialWrite, client.spaces[initialSpace].nextPN
		if err := client.CloseTransportError(0xa, 6, strings.Repeat("x", 800), now); err != nil {
			t.Fatal(size, err)
		}
		b, err := client.NextDatagram(now)
		if err != nil || len(b) < 1200 || len(b) > 1280 {
			t.Fatal("token of", size, "closes with", len(b), err)
		}
		h, err := wire.ParseHeader(b, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, plain, _, err := keys.Open(bytes.Clone(b), h.PNOffset, pn)
		if err != nil {
			t.Fatal(err)
		}
		f, _, err := wire.ConsumeFrame(plain)
		if frame, ok := f.(wire.ConnectionCloseFrame); err != nil || !ok || frame.ErrorCode != 0xa || len(frame.Reason) != 0 && len(frame.Reason) != 800 {
			t.Fatal("token of", size, "close", f, err)
		}
	}
}

// An ACK-only Initial is in flight for its padding alone (RFC 9002 section 2),
// and has none when the packet after it fills the datagram exactly.
func TestInitialWithoutPaddingNotInFlight(t *testing.T) {
	exact := 0
	for size := 1040; size < 1120; size++ {
		client, server := testPair(t, wire.Version1)
		now := time.Unix(100, 0)
		deliver(t, server, drain(t, client, now), now)
		server.spaces[initialSpace].releaseQueue()
		server.spaces[applicationSpace].releaseQueue()
		s := &server.spaces[handshakeSpace]
		s.queue[0].frame = wire.CryptoFrame{Data: make([]byte, size)}
		b, err := server.NextDatagram(now)
		if err != nil {
			t.Fatal(err)
		}
		h, err := wire.ParseHeader(b, 0)
		if err != nil || h.Type != wire.Initial {
			t.Fatal("fixture", h.Type, err)
		}
		want := uint64(len(b))
		if handshake := len(b) - h.PacketLen; handshake > 0 {
			_, plain, _, err := server.initialWrite.Open(bytes.Clone(b[:h.PacketLen]), h.PNOffset, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, n, err := wire.ConsumeFrame(plain); err != nil {
				t.Fatal(err)
			} else if n == len(plain) {
				exact++
				want = uint64(handshake)
			}
		}
		if got := server.recovery.BytesInFlight; got != want {
			t.Fatal("size", size, "in flight", got, "want", want)
		}
	}
	if exact == 0 {
		t.Fatal("no size filled the datagram exactly")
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

// The largest close frame goes out without the type of the frame at fault, and
// no close is sent at all rather than one larger than the packet limit.
func TestCloseBesideLongToken(t *testing.T) {
	for _, grown := range []bool{false, true} {
		client, _ := testPair(t, wire.Version1)
		now := time.Unix(100, 0)
		drain(t, client, now)
		if err := client.HandleDatagram(retryPacket(t, client, []byte("retrycid"), bytes.Repeat([]byte{7}, 1140)), now); err != nil {
			t.Fatal(err)
		}
		if grown {
			client.peerCID = bytes.Repeat([]byte{9}, 20)
		}
		keys, pn := client.initialWrite, client.spaces[initialSpace].nextPN
		err := client.CloseTransportError(wire.MaxVarint, wire.MaxVarint, "reason", now)
		if grown {
			if err == nil || client.err == nil {
				t.Fatal("oversized close", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		b, err := client.NextDatagram(now)
		if err != nil || len(b) != 1200 {
			t.Fatal("closes with", len(b), err)
		}
		h, err := wire.ParseHeader(b, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, plain, _, err := keys.Open(bytes.Clone(b), h.PNOffset, pn)
		if err != nil {
			t.Fatal(err)
		}
		f, _, err := wire.ConsumeFrame(plain)
		if frame, ok := f.(wire.ConnectionCloseFrame); err != nil || !ok || frame.ErrorCode != wire.MaxVarint || frame.TriggerFrame != 0 {
			t.Fatal("close", f, err)
		}
	}
}

// Without room to close in an Initial, a client with Handshake keys still
// closes in a Handshake packet.
func TestCloseSkipsFullInitial(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	deliver(t, client, drain(t, server, now), now)
	if client.writeKeys(initialSpace) == nil || client.writeKeys(handshakeSpace) == nil {
		t.Fatal("fixture")
	}
	client.retryToken = make([]byte, 1160)
	if err := client.CloseTransportError(0xa, 6, "reason", now); err != nil {
		t.Fatal(err)
	}
	got := flightTypes(t, drain(t, client, now))
	if !strings.Contains(got, "H") || strings.Contains(got, "I") {
		t.Fatal("closed with", got)
	}
}

// A handshake PTO exempts two datagrams from the congestion window, however
// its packets are spread over them.
func TestHandshakePTOExemptsTwoDatagrams(t *testing.T) {
	for name, tc := range map[string]struct {
		initials, handshakes int
		room                 uint64 // left in the congestion window
		want                 string
	}{
		"Initials ahead of the probe":  {2, 1, 0, "I | H"},
		"probe follows an ACK":         {0, 3, 1500, "I+H | H"},
		"probe follows a sent Initial": {1, 3, 0, "I | H"},
	} {
		client, server := testPair(t, wire.Version1)
		now := time.Unix(100, 0)
		deliver(t, server, drain(t, client, now), now)
		server.budget = Amplification{credit: 100000}
		drain(t, server, now)
		for space, n := range []int{tc.initials, tc.handshakes} {
			s := &server.spaces[space]
			s.sent, s.queue = sentItems{}, nil
			s.clearACK()
			for range n {
				if err := server.enqueue(space, wire.CryptoFrame{Data: make([]byte, 1000)}, 1000); err != nil {
					t.Fatal(err)
				}
			}
		}
		server.spaces[applicationSpace].clearACK()
		if tc.initials == 0 {
			server.spaces[initialSpace].ackPending = true
		}
		if err := server.addHandshakeProbe(handshakeSpace); err != nil {
			t.Fatal(err)
		}
		server.recovery.BytesInFlight = server.congestion.Window() - tc.room
		if got := flightTypes(t, drain(t, server, now)); got != tc.want {
			t.Fatal(name, "sent", got, "want", tc.want)
		}
		if server.probing(initialSpace) || server.probing(handshakeSpace) || server.probeOwed != [2]bool{} {
			t.Fatal(name, "left an exemption")
		}
	}
}

// An exemption nothing used ends with the ACK that makes probing needless.
func TestHandshakeACKEndsProbing(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	drain(t, server, now)
	server.handshakeProbes = 1
	if err := server.handleAck(initialSpace, wire.AckFrame{Ranges: []wire.AckRange{{}}}, now.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if server.probing(handshakeSpace) {
		t.Fatal("still exempt")
	}
}

// A Handshake PTO sends a Handshake packet, whatever Initials are queued: one
// must not take the last of the credit, nor an ACK for one end the exemption.
func TestHandshakePTOSendsHandshake(t *testing.T) {
	for _, acked := range []bool{false, true} {
		client, server := testPair(t, wire.Version1)
		now := time.Unix(100, 0)
		deliver(t, server, drain(t, client, now), now)
		server.budget = Amplification{credit: 100000}
		drain(t, server, now)
		for space := range 2 {
			if err := server.enqueue(space, wire.CryptoFrame{Data: make([]byte, 1000)}, 1000); err != nil {
				t.Fatal(err)
			}
		}
		if err := server.addHandshakeProbe(handshakeSpace); err != nil {
			t.Fatal(err)
		}
		if acked {
			if err := server.handleAck(initialSpace, wire.AckFrame{Ranges: []wire.AckRange{{}}}, now.Add(time.Millisecond)); err != nil {
				t.Fatal(err)
			}
		} else {
			server.budget = Amplification{credit: 1200}
		}
		server.recovery.BytesInFlight = server.congestion.Window()
		if got := flightTypes(t, drain(t, server, now)); !strings.Contains(got, "H") {
			t.Fatal("sent", got, "after an ACK", acked)
		}
	}
}

// With credit for one datagram, a Handshake PTO still takes along an Initial
// that fits, queued or already sent: without it, the client may not have the
// keys for the rest.
func TestHandshakePTOTakesInitialAlong(t *testing.T) {
	for size, want := range map[int]string{300: "I+H", 1000: "H"} {
		for _, sent := range []bool{false, true} {
			client, server := testPair(t, wire.Version1)
			now := time.Unix(100, 0)
			deliver(t, server, drain(t, client, now), now)
			server.budget = Amplification{credit: 100000}
			drain(t, server, now)
			server.spaces[applicationSpace].clearACK()
			for space, n := range []int{300, size} {
				s := &server.spaces[space]
				s.sent, s.queue = sentItems{}, nil
				if err := server.enqueue(space, wire.CryptoFrame{Data: make([]byte, n)}, n); err != nil {
					t.Fatal(err)
				}
			}
			if s := &server.spaces[initialSpace]; sent {
				s.clearACK()
				s.queue[0].queued = false
				s.sent.set(0, s.queue[0])
				s.queue = nil
			}
			server.budget = Amplification{credit: 1300}
			if err := server.addHandshakeProbe(handshakeSpace); err != nil {
				t.Fatal(err)
			}
			if got := flightTypes(t, drain(t, server, now)); got != want {
				t.Fatal("Handshake data of", size, "sent", got, "want", want, "Initial already sent", sent)
			}
		}
	}
}

// On short credit, an Initial already sent that fits beside no Handshake packet
// must not keep a second Handshake packet from going out.
func TestHandshakePTOSpendsShortCredit(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	server.budget = Amplification{credit: 100000}
	drain(t, server, now)
	server.spaces[applicationSpace].clearACK()
	for space, sizes := range [][]int{{900}, {1050, 600}} {
		s := &server.spaces[space]
		s.sent, s.queue = sentItems{}, nil
		s.clearACK()
		for _, n := range sizes {
			if err := server.enqueue(space, wire.CryptoFrame{Data: make([]byte, n)}, n); err != nil {
				t.Fatal(err)
			}
		}
		for i, item := range s.queue {
			if space == initialSpace || i > 0 { // all but the probe
				item.queued = false
				s.sent.set(uint64(i), item)
			}
		}
		s.queue = s.queue[:space]
	}
	server.budget = Amplification{credit: 2000}
	if err := server.addHandshakeProbe(handshakeSpace); err != nil {
		t.Fatal(err)
	}
	if got := flightTypes(t, drain(t, server, now)); got != "H | H" {
		t.Fatal("sent", got)
	}
}

// That Handshake packet goes out even if it fits beside no Initial.
func TestClientPTOProvesAddressBesideFullInitials(t *testing.T) {
	for _, queued := range []bool{false, true} {
		client, server := testPair(t, wire.Version1)
		now := time.Unix(100, 0)
		deliver(t, server, drain(t, client, now), now)
		for _, b := range drainPackets(t, server, now) {
			h, err := client.parseHeader(b)
			if err != nil {
				t.Fatal(err)
			}
			if h.Type == wire.Initial {
				deliver(t, client, [][]byte{b}, now)
			}
		}
		client.retryToken = make([]byte, 1100)
		chunk, err := client.cryptoChunk(initialSpace)
		if err != nil {
			t.Fatal(err)
		}
		client.spaces[initialSpace].clearACK()
		for range 2 {
			if err := client.enqueue(initialSpace, wire.CryptoFrame{Data: make([]byte, chunk)}, chunk); err != nil {
				t.Fatal(err)
			}
		}
		if queued {
			if err := client.enqueue(handshakeSpace, wire.CryptoFrame{Data: make([]byte, 50)}, 50); err != nil {
				t.Fatal(err)
			}
		}
		client.recovery.BytesInFlight = 1 << 30
		if err := client.addHandshakeProbe(initialSpace); err != nil {
			t.Fatal(err)
		}
		if got := flightTypes(t, drain(t, client, now)); got != "I | H" {
			t.Fatal("Handshake data queued", queued, "probes", got)
		}
	}
}

// mixServer is a server for checkMix, which each may use a few hundred times: as
// nothing it sends is ever acknowledged, it runs out of room to track more.
func mixServer(t *testing.T, limit uint16) (*Conn, time.Time) {
	t.Helper()
	server, now := probingServer(t)
	server.config.InitialPacketSize = limit
	server.peerParams.MaxUDPPayloadSize = 1452
	return server, now
}

// checkMix sets up what a server has queued, sent and owes in the two handshake
// spaces, and maybe 1-RTT data of other bytes, with the congestion window full.
// Whatever the mix, a PTO must send what RFC 9002 section 6.2.4 asks, and what
// it planned, and waste nothing. Bits 0 and 1 of flags are the ACKs owed, bits 2
// and 3 whether data is queued rather than in flight.
func checkMix(t *testing.T, server *Conn, now time.Time, name string, pto int, mix [2][]int, flags int, credit uint64, limit uint16, other int) {
	t.Helper()
	var all [2][]*sendItem
	for space, sizes := range mix {
		s := &server.spaces[space]
		s.sent, s.queue = sentItems{}, nil
		s.clearACK()
		if flags&(1<<space) != 0 {
			s.ackPending = space == initialSpace // due, or a Handshake ACK could go alone
			s.unackedEliciting = 1
			if _, ok := s.received.Largest(); !ok {
				if _, err := s.received.Record(0, now); err != nil {
					t.Fatal(err)
				}
			}
		}
		for i, n := range sizes {
			item := &sendItem{frame: wire.CryptoFrame{Data: make([]byte, n)}, transmitted: true}
			all[space] = append(all[space], item)
			// The PTO has queued its probe, and the rest is
			// either still queued or in flight.
			if space == pto && i == 0 || flags&(4<<space) != 0 {
				item.queued = true
				s.appendQueue(item)
			} else {
				s.sent.set(uint64(i), item)
			}
		}
	}
	app := &server.spaces[applicationSpace]
	app.sent, app.queue = sentItems{}, nil
	server.probeAllowance = other > 0 // the window is full
	if other > 0 {
		app.appendQueue(&sendItem{frame: wire.CryptoFrame{Data: make([]byte, other)}, queued: true})
	}
	server.budget = Amplification{credit: credit}
	size := func(space, i int) int {
		if space == initialSpace {
			return minimumQUICMTU
		}
		return server.handshakePacketSize(space, all[space][i], 0)
	}
	probeFits := uint64(size(pto, 0)) <= credit
	together := len(mix[initialSpace]) > 0 && len(mix[handshakeSpace]) > 0 && credit >= 1200
	least := uint64(minimumQUICMTU) // for a datagram with both
	if together {
		both := server.handshakePacketSize(initialSpace, all[initialSpace][0], minimumQUICMTU) + server.handshakePacketSize(handshakeSpace, all[handshakeSpace][0], 0)
		if both > minimumQUICMTU {
			least = uint64(limit)
		}
		together = uint64(both) <= least && credit >= least
	}

	if err := server.addHandshakeProbe(pto); err != nil {
		t.Fatal(name, err)
	}
	plan := server.planProbes([2][]*sendItem{server.spaces[initialSpace].queue, server.spaces[handshakeSpace].queue})
	server.recovery.BytesInFlight = server.congestion.Window()
	var flight [][]byte
	for {
		b, err := server.NextDatagram(now)
		if err != nil {
			t.Fatal(name, err)
		}
		if b == nil {
			break
		}
		if b[0]&0x80 != 0 {
			flight = append(flight, b)
		}
	}
	got := flightTypes(t, flight)
	left := server.budget.credit
	packets := strings.Count(got, "I") + strings.Count(got, "H")
	if len(flight) > 2 || len(flight) != plan.datagrams || packets != plan.sent[0]+plan.sent[1] || strings.Count(got, "I") != plan.sent[initialSpace] {
		t.Fatal(name, "sent", got, "planned", plan)
	}
	if probeFits && !strings.Contains(got, []string{"I", "H"}[pto]) {
		t.Fatal(name, "sent", got, "without the probe")
	}
	if pto == handshakeSpace && len(mix[initialSpace]) > 0 && credit >= uint64(minimumQUICMTU+size(pto, 0)) && !strings.Contains(got, "I") {
		t.Fatal(name, "sent", got, "though there is credit for both")
	}
	if together && !strings.Contains(got, "I") {
		t.Fatal(name, "sent", got, "without the Initial that fits")
	}
	if got == "I" {
		left = credit - minimumQUICMTU // it needn't be larger
	} else if got == "I+H" && together {
		left = credit - least
	}
	for space := range all {
		seen := map[*sendItem]bool{}
		for _, item := range server.spaces[space].queue {
			if seen[item] {
				t.Fatal(name, "sent", got, "and left an item queued twice")
			}
			seen[item] = true
		}
	}
	if len(flight) < 2 && probeFits && other == 0 { // else one is kept for it
		for space := range all {
			// Queued data goes in order: only the front counts.
			front := server.nextHandshakeItem(space)
			for i, item := range all[space] {
				if (front == nil || item == front) && uint64(size(space, i)) <= left {
					t.Fatal(name, "sent", got, "leaving credit of", left)
				}
			}
		}
	}
}

func TestHandshakePTOEveryMix(t *testing.T) {
	const small, medium, large = 100, 500, 1050
	mixes := [][]int{{}, {small}, {medium}, {large}, {small, small}, {large, small}, {medium, medium}, {small, large}, {large, medium}, {large, large, small}}
	checked := 0
	for _, limit := range []uint16{1200, 1280, 1452} {
		for pto := range 2 {
			for _, initials := range mixes {
				for _, handshakes := range mixes {
					server, now := mixServer(t, limit)
					for flags := range 16 {
						for _, credit := range []uint64{100, 700, 1200, 1300, 1500, 1900, 2148, 2350, 2450, 2600, 1 << 20} {
							mix := [2][]int{initials, handshakes}
							if len(mix[pto]) == 0 || pto == initialSpace && credit < minimumQUICMTU {
								continue // the timer waits for more credit
							}
							checked++
							name := fmt.Sprintf("limit %d, PTO of space %d, Initial %v, Handshake %v, flags %04b, credit %d", limit, pto, initials, handshakes, flags, credit)
							checkMix(t, server, now, name, pto, mix, flags, credit, limit, 0)
						}
					}
				}
			}
		}
	}
	if checked < 10000 {
		t.Fatal("only", checked, "mixes")
	}
}

// Random sizes and credits find the edges that chosen ones miss.
func TestHandshakePTORandomMixes(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 600 {
		limit := uint16(1200 + rng.IntN(253))
		server, now := mixServer(t, limit)
		for space := range 2 {
			for pn := range rng.IntN(80) { // ACKs of all sizes
				if _, err := server.spaces[space].received.Record(uint64(100+2*pn), now); err != nil {
					t.Fatal(err)
				}
			}
		}
		for range 200 {
			var mix [2][]int
			for space := range mix {
				for range rng.IntN(4) {
					mix[space] = append(mix[space], 1+rng.IntN(1100))
				}
			}
			pto, flags, credit, other := rng.IntN(2), rng.IntN(16), uint64(40+rng.IntN(3000)), 0
			if rng.IntN(3) == 0 {
				other = 1 + rng.IntN(300)
			}
			if len(mix[pto]) == 0 || pto == initialSpace && credit < minimumQUICMTU {
				continue
			}
			name := fmt.Sprintf("limit %d, PTO of space %d, Initial %v, Handshake %v, flags %04b, credit %d, 1-RTT %d", limit, pto, mix[0], mix[1], flags, credit, other)
			checkMix(t, server, now, name, pto, mix, flags, credit, limit, other)
		}
	}
}

// An ACK gives way if only it keeps a Handshake packet out of an Initial's
// datagram.
func TestACKGivesWayToSharing(t *testing.T) {
	shared := 0
	for n := 900; n < 1100; n++ {
		client, server := testPair(t, wire.Version1)
		now := time.Unix(100, 0)
		deliver(t, server, drain(t, client, now), now)
		server.budget = Amplification{credit: 1 << 20}
		drain(t, server, now)
		server.spaces[applicationSpace].clearACK()
		for space, size := range []int{50, n} {
			s := &server.spaces[space]
			s.sent, s.queue = sentItems{}, nil
			s.clearACK()
			if err := server.enqueue(space, wire.CryptoFrame{Data: make([]byte, size)}, size); err != nil {
				t.Fatal(err)
			}
		}
		s := &server.spaces[handshakeSpace]
		want := "H"
		// Sized before an ACK is owed.
		if server.handshakePacketSize(initialSpace, server.spaces[initialSpace].queue[0], 0)+server.handshakePacketSize(handshakeSpace, s.queue[0], 0) <= 1200 {
			want = "I+H"
			shared++
		}
		if _, err := s.received.Record(0, now); err != nil {
			t.Fatal(err)
		}
		s.unackedEliciting = 1
		if err := server.addHandshakeProbe(handshakeSpace); err != nil {
			t.Fatal(err)
		}
		server.budget = Amplification{credit: 1200}
		if got := flightTypes(t, drain(t, server, now)); got != want {
			t.Fatal("Handshake data of", n, "sent", got, "want", want)
		}
	}
	if shared == 0 || shared == 200 {
		t.Fatal("fixture", shared)
	}
}

// Nor may an Initial that only acknowledges take the credit of the probe.
func TestInitialACKLeavesProbeCredit(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	server.budget = Amplification{credit: 1 << 20}
	drain(t, server, now)
	server.spaces[applicationSpace].clearACK()
	for space := range 2 {
		s := &server.spaces[space]
		s.sent, s.queue = sentItems{}, nil
		s.clearACK()
	}
	server.spaces[initialSpace].ackPending = true
	if err := server.enqueue(handshakeSpace, wire.CryptoFrame{Data: make([]byte, 1110)}, 1110); err != nil {
		t.Fatal(err)
	}
	if err := server.addHandshakeProbe(handshakeSpace); err != nil {
		t.Fatal(err)
	}
	server.budget = Amplification{credit: 1250}
	if got := flightTypes(t, drain(t, server, now)); got != "H" {
		t.Fatal("sent", got)
	}
}

// probingServer is a server with both handshake spaces in use, nothing queued
// or sent in them, and a full congestion window.
func probingServer(t *testing.T) (*Conn, time.Time) {
	t.Helper()
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	deliver(t, server, drain(t, client, now), now)
	server.budget = Amplification{credit: 1 << 20}
	drain(t, server, now)
	server.spaces[applicationSpace].clearACK()
	for space := range 2 {
		s := &server.spaces[space]
		s.sent, s.queue = sentItems{}, nil
		s.clearACK()
	}
	server.recovery.BytesInFlight = server.congestion.Window()
	return server, now
}

// PTOs that find too little credit must not pile up copies for later.
func TestHandshakePTOQueueStaysShort(t *testing.T) {
	server, now := probingServer(t)
	server.budget = Amplification{credit: 100}
	for _, n := range []int{10, 1100} {
		if err := server.enqueue(handshakeSpace, wire.CryptoFrame{Data: make([]byte, n)}, n); err != nil {
			t.Fatal(err)
		}
	}
	for range 5 {
		if err := server.addHandshakeProbe(handshakeSpace); err != nil {
			t.Fatal(err)
		}
		if n := len(server.spaces[handshakeSpace].queue); n != 2 {
			t.Fatal("queued", n)
		}
	}
	// What can be sent twice is, whatever waits behind it.
	server.budget = Amplification{credit: 200}
	if err := server.addHandshakeProbe(handshakeSpace); err != nil {
		t.Fatal(err)
	}
	if got := flightTypes(t, drain(t, server, now)); got != "H | H" {
		t.Fatal("sent", got)
	}
}

// Once the client is known to have its Handshake keys, no Initial is owed and
// what was left of its PTO's exemption ends, unless a Handshake packet is owed.
func TestDiscardInitialEndsProbing(t *testing.T) {
	for space, want := range []bool{false, true} {
		server, _ := probingServer(t)
		if err := server.enqueue(space, wire.CryptoFrame{Data: make([]byte, 100)}, 100); err != nil {
			t.Fatal(err)
		}
		if err := server.addHandshakeProbe(space); err != nil {
			t.Fatal(err)
		}
		server.discard(initialSpace)
		if got := server.probing(handshakeSpace); got != want {
			t.Fatal("PTO of space", space, "leaves probing", got)
		}
	}
}

// The last probe isn't kept for a space with nothing to send.
func TestProbeNotKeptForEmptySpace(t *testing.T) {
	server, now := probingServer(t)
	for range 2 {
		if err := server.enqueue(initialSpace, wire.CryptoFrame{Data: make([]byte, 1000)}, 1000); err != nil {
			t.Fatal(err)
		}
	}
	if err := server.enqueue(handshakeSpace, wire.CryptoFrame{Data: make([]byte, 100)}, 100); err != nil {
		t.Fatal(err)
	}
	if err := server.addHandshakeProbe(handshakeSpace); err != nil {
		t.Fatal(err)
	}
	server.spaces[handshakeSpace].queue[0].acked = true // by a late ACK of a packet declared lost
	if got := flightTypes(t, drain(t, server, now)); got != "I | I" {
		t.Fatal("sent", got)
	}
}

// A server without credit for an Initial has no Initial PTO, but resends its
// ServerHello as soon as the client's next datagram brings credit.
func TestInitialPTOWaitsForCredit(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	now := time.Unix(100, 0)
	hello := drain(t, client, now)
	deliver(t, server, hello, now)
	drain(t, server, now) // lost
	if client.writeKeys(handshakeSpace) != nil {
		t.Fatal("fixture")
	}
	server.budget = Amplification{credit: 600}
	server.armTimer(now)
	for range 3 {
		now = server.timer.Deadline()
		if now.IsZero() {
			t.Fatal("no Handshake PTO")
		}
		if err := server.HandleTimeout(now); err != nil {
			t.Fatal(err)
		}
		next := uint64(0)
		for _, item := range server.spaces[initialSpace].queue {
			f, ok := item.frame.(wire.CryptoFrame)
			if !ok || f.Offset != next {
				t.Fatalf("Initial %T queued, want the ServerHello from %d once", item.frame, next)
			}
			next += uint64(len(f.Data))
		}
		if next == 0 {
			t.Fatal("ServerHello not queued")
		}
		if got := flightTypes(t, drain(t, server, now)); strings.Contains(got, "I") || got == "" {
			t.Fatal("sent", got)
		}
		server.budget = Amplification{credit: 600}
		server.armTimer(now)
	}
	if err := client.HandleTimeout(client.timer.Deadline()); err != nil {
		t.Fatal(err)
	}
	deliver(t, server, drain(t, client, now), now)
	deliver(t, client, drain(t, server, now), now)
	if client.writeKeys(handshakeSpace) == nil {
		t.Fatal("no ServerHello")
	}
}

// Nor does a Handshake probe that takes an Initial's credit leave it behind.
func TestHandshakePTOQueuesInitialForLater(t *testing.T) {
	server, now := probingServer(t)
	hello := &sendItem{frame: wire.CryptoFrame{Data: make([]byte, 1000)}, transmitted: true}
	server.spaces[initialSpace].sent.set(0, hello)
	if err := server.enqueue(handshakeSpace, wire.CryptoFrame{Data: make([]byte, 1000)}, 1000); err != nil {
		t.Fatal(err)
	}
	server.budget = Amplification{credit: 1300}
	if err := server.addHandshakeProbe(handshakeSpace); err != nil {
		t.Fatal(err)
	}
	if got := flightTypes(t, drain(t, server, now)); got != "H" {
		t.Fatal("sent", got)
	}
	server.budget = Amplification{credit: 3600}
	if got := flightTypes(t, drain(t, server, now)); got != "I" {
		t.Fatal("then sent", got)
	}
}

// A 1-RTT packet that shares a probe's datagram must not take the credit that
// the other handshake packet needs.
func TestFollowerLeavesProbesTheirCredit(t *testing.T) {
	for _, sizes := range [][2]int{{950, 500}, {1000, 100}, {500, 1000}, {1000, 1000}} {
		for credit := uint64(1210); credit < 2700; credit += 10 {
			server, now := probingServer(t)
			server.recovery.BytesInFlight = 0
			for space, n := range sizes {
				if err := server.enqueue(space, wire.CryptoFrame{Data: make([]byte, n)}, n); err != nil {
					t.Fatal(err)
				}
			}
			if err := server.enqueue(applicationSpace, wire.CryptoFrame{Data: make([]byte, 60)}, 60); err != nil {
				t.Fatal(err)
			}
			if err := server.addHandshakeProbe(handshakeSpace); err != nil {
				t.Fatal(err)
			}
			server.budget = Amplification{credit: credit}
			both := uint64(minimumQUICMTU + server.handshakePacketSize(handshakeSpace, server.spaces[handshakeSpace].queue[0], 0))
			got := flightTypes(t, drain(t, server, now))
			if !strings.Contains(got, "H") || credit >= both && !strings.Contains(got, "I") {
				t.Fatal("sizes", sizes, "credit", credit, "sent", got)
			}
		}
	}
}

// Nor is it kept for a space that only owes an ACK, which is no probe.
func TestProbeNotKeptForACK(t *testing.T) {
	server, now := probingServer(t)
	for space, count := range []int{1, 2} {
		for range count {
			if err := server.enqueue(space, wire.CryptoFrame{Data: make([]byte, 1100)}, 1100); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := server.addHandshakeProbe(initialSpace); err != nil {
		t.Fatal(err)
	}
	server.spaces[initialSpace].queue[0].acked = true // by a late ACK of a packet declared lost
	server.spaces[initialSpace].ackPending = true
	if got := flightTypes(t, drain(t, server, now)); got != "H | H" {
		t.Fatal("sent", got)
	}
}
