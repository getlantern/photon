package transport

import (
	"bytes"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// STREAM data sized for a packet fills it, whatever the lengths of its
// headers, but for a byte or two where a varint changes width.
func TestStreamPayloadFillsPacket(t *testing.T) {
	for _, limit := range []int{1200, 1452, 16500, 65527} {
		a := newPathApplication(recovery.NewRenoAlgorithm)
		m, _ := newMTUSearch(limit)
		m.confirmed = limit
		a.mtu = &m
		for _, cidLen := range []int{1, 4, 8, 20} {
			for _, id := range []uint64{0, 64, 1 << 14, 1 << 30} {
				for _, offset := range []uint64{0, 1, 64, 1 << 14, 1 << 30} {
					f := wire.StreamFrame{StreamID: id, Offset: offset, Data: make([]byte, a.streamRoom(cidLen, id, offset))}
					encoded, err := f.Append(nil)
					if err != nil {
						t.Fatal(err)
					}
					if size := 1 + cidLen + 4 + len(encoded) + 16; size > limit || size < limit-2 || !a.streamFits(cidLen, f) {
						t.Errorf("limit %d, CID of %d, stream %d at %d: packet of %d", limit, cidLen, id, offset, size)
					}
					f.Data = make([]byte, len(f.Data)+3)
					if a.streamFits(cidLen, f) {
						t.Errorf("limit %d, CID of %d, stream %d at %d: 3 bytes more fit", limit, cidLen, id, offset)
					}
				}
			}
		}
	}
}

// fitTestPath is a settled pair whose client c sends packets of 1452 through
// the path engine, on path zero alone.
func fitTestPath(t *testing.T) (c *Conn, app *pathApplication, id uint64) {
	t.Helper()
	c, _, _ = batchTestPair(t, wire.Version1, true)
	openWindow(c)
	app = c.multipath.zero.application
	m, _ := newMTUSearch(1452)
	m.confirmed = 1452
	app.mtu = &m
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	return c, app, id
}

func writeFrame(t *testing.T, c *Conn, id uint64) int {
	t.Helper()
	n, err := c.WriteStream(id, make([]byte, 2000), false)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// While the peer sends too, full packets leave room for an ACK, until it has
// acknowledged a packet sent since its last data.
func TestStreamPayloadLeavesRoomForACK(t *testing.T) {
	c, app, id := fitTestPath(t)
	const roomy = 1452 - (minimumQUICMTU - portableStreamPayload)
	cidLen := c.multipath.zero.sendingCIDLen()
	if n, want := writeFrame(t, c, id), app.streamRoom(cidLen, id, 0); n != want || n <= roomy {
		t.Fatal("only sending: wrote", n, "want", want)
	}
	now := time.Unix(200, 0)
	receive := func(f wire.StreamFrame) {
		t.Helper()
		if err := c.dispatchMultipathPacket(&pathPacket{receipt: NewPacket, streams: []wire.StreamFrame{f}}, now); err != nil {
			t.Fatal(err)
		}
	}
	receive(wire.StreamFrame{StreamID: id, Data: []byte("a request")})
	offset := c.streams.objects[id].send.Offset()
	if n, want := writeFrame(t, c, id), app.streamRoom(cidLen, id, offset); n != want {
		t.Fatal("after one packet: wrote", n, "want", want)
	}
	receive(wire.StreamFrame{StreamID: id, Offset: 9, Data: []byte("small")})
	if n := writeFrame(t, c, id); n != roomy {
		t.Fatal("receiving: wrote", n, "want", roomy)
	}
	pn := app.space.nextPN
	if packet, err := c.nextPacketOnPath(0, now); err != nil || packet == nil {
		t.Fatal(packet, err)
	}
	if n := writeFrame(t, c, id); n != roomy {
		t.Fatal("before the acknowledgment: wrote", n, "want", roomy)
	}
	ack := wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}
	if _, err := app.sent.OnACK(recovery.Application, ack, now.Add(time.Millisecond), 0, 0, true); err != nil {
		t.Fatal(err)
	}
	offset = c.streams.objects[id].send.Offset()
	if n, want := writeFrame(t, c, id), app.streamRoom(cidLen, id, offset); n != want {
		t.Fatal("a round trip after its data: wrote", n, "want", want)
	}
}

// An ACK owed to a peer that starts to send goes ahead of data already queued
// with no room for it. One owed for a request waits.
func TestStreamPayloadBacklogLetsACKPass(t *testing.T) {
	c, app, id := fitTestPath(t)
	now := time.Unix(200, 0)
	writeFrame(t, c, id)
	writeFrame(t, c, id)
	next := func() bool {
		t.Helper()
		app.space.ackPending, app.space.unackedEliciting, app.space.ackDueAt = false, 1, now.Add(time.Hour)
		queued := len(app.space.queue)
		if packet, err := c.nextPacketOnPath(0, now); err != nil || packet == nil {
			t.Fatal(packet, err)
		}
		return len(app.space.queue) == queued
	}
	receive := func(pn uint64) {
		if _, err := app.space.received.Record(pn, now); err != nil {
			t.Fatal(err)
		}
		if err := c.dispatchMultipathPacket(&pathPacket{receipt: NewPacket, number: pn, frames: []wire.Frame{wire.DatagramFrame{Data: []byte("data")}}}, now); err != nil {
			t.Fatal(err)
		}
	}
	receive(1000)
	if next() {
		t.Fatal("the ACK of a request went ahead of data")
	}
	receive(1001)
	receive(1002)
	inFlight, open := app.sent.BytesInFlight, app.congestion
	app.sent.BytesInFlight, app.congestion = 1<<30, open.(openController).Controller
	app.space.unackedEliciting, app.space.ackDueAt = 1, now.Add(time.Hour)
	if packet, err := c.nextPacketOnPath(0, now); err != nil || packet != nil {
		t.Fatal("an ACK went ahead of data that couldn't leave", err)
	}
	app.sent.BytesInFlight, app.congestion = inFlight, open
	state := app.validation.state
	app.mtuNeedsValidation, app.validation.state = true, PathValidating
	if c.ackCannotRide(app, c.multipath.zero.sendingCIDLen(), now) {
		t.Fatal("an ACK would go ahead of data waiting for validation")
	}
	app.mtuNeedsValidation, app.validation.state = false, state
	app.mtu.confirmed = minimumQUICMTU
	if c.ackCannotRide(app, c.multipath.zero.sendingCIDLen(), now) {
		t.Fatal("an ACK would go ahead of data to be split")
	}
	app.mtu.confirmed = 1452
	if !next() {
		t.Fatal("the ACK waited behind queued data")
	}
	if app.space.unackedEliciting != 0 {
		t.Fatal("ACK still owed")
	}
	// Data queued since leaves the ACK room, and carries it.
	if packet, err := c.nextPacketOnPath(0, now); err != nil || packet == nil || len(app.space.queue) != 0 {
		t.Fatal("backlog not sent", err)
	}
	writeFrame(t, c, id)
	if next() || app.space.unackedEliciting != 0 {
		t.Fatal("the ACK didn't ride along with data that had room")
	}
}

// Requests a round trip apart don't add up, and DATAGRAMs count too.
func TestStreamPayloadCountsPeerPackets(t *testing.T) {
	c, app, id := fitTestPath(t)
	receive := func(acks ...wire.Frame) {
		t.Helper()
		frames := append(acks, wire.DatagramFrame{Data: []byte("data")})
		if err := c.dispatchMultipathPacket(&pathPacket{receipt: NewPacket, frames: frames}, time.Unix(200, 0)); err != nil {
			t.Fatal(err)
		}
	}
	// Each request carries the ACK of the last response.
	var acks []wire.Frame
	for i := range 5 {
		receive(acks...)
		if c.peerSending() {
			t.Fatal("sending after request", i)
		}
		writeFrame(t, c, id)
		pn, now := app.space.nextPN, time.Unix(200+int64(i), 0)
		if packet, err := c.nextPacketOnPath(0, now); err != nil || packet == nil {
			t.Fatal(packet, err)
		}
		acks = []wire.Frame{wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}}
	}
	receive(acks...)
	receive()
	if !c.peerSending() {
		t.Fatal("two packets of DATAGRAMs in a round trip not counted")
	}
}

// At the minimum packet size, and with several paths, frames stay portable.
// Whole writes go out in portable chunks, and fail the connection if one falls
// short.
func TestStreamPayloadStaysPortable(t *testing.T) {
	c, app, id := fitTestPath(t)
	app.mtu.confirmed = minimumQUICMTU
	if n := writeFrame(t, c, id); n != portableStreamPayload || c.queuedBytes >= 2*portableStreamPayload {
		t.Fatal("minimum size: wrote", n, "charged", c.queuedBytes)
	}
	if err := c.TryWriteStreamAll(id, make([]byte, 3*portableStreamPayload)); err != nil || c.err != nil {
		t.Fatal(err, c.err)
	}

	c, _ = sendingPathPair(t, wire.Version1)
	c.multipath.paths[0].application.mtu = &mtuSearch{confirmed: 1452}
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if n, want := writeFrame(t, c, id), 1452-(minimumQUICMTU-portableStreamPayload); n != want {
		t.Fatal("two paths: wrote", n, "want", want)
	}
}

// Data sized for a short peer CID is split, losing nothing, when the path
// comes to send with a longer one.
func TestStreamPayloadSplitsForLongerCID(t *testing.T) {
	c, app, id := fitTestPath(t)
	data := bytes.Repeat([]byte("0123456789abcdef"), 100)
	n, err := c.WriteStream(id, data, false)
	if err != nil {
		t.Fatal(err)
	}
	peer := c.multipath.zero.peer
	longer := peer.currentID()
	longer.cid = bytes.Repeat([]byte{9}, 20)
	peer.setActive(peer.current, longer)
	if app.streamFits(20, app.space.queue[0].frame.(wire.StreamFrame)) {
		t.Fatal("still fits: nothing to split")
	}
	for i := 0; len(app.space.queue) != 0; i++ {
		packet, err := c.nextPacketOnPathMode(0, 0, time.Unix(200+int64(i), 0), false)
		if err != nil || packet == nil || len(packet) > 1452 {
			t.Fatal("packet", i, len(packet), err)
		}
	}
	got, sent := make([]byte, n), 0
	for number, ok := app.space.sent.first(); ok; number, ok = app.space.sent.after(number) {
		if f, ok := app.space.sent.get(number).frame.(wire.StreamFrame); ok {
			sent += copy(got[f.Offset:], f.Data)
		}
	}
	if sent != n || !bytes.Equal(got, data[:n]) {
		t.Fatal("sent", sent, "bytes of", n)
	}
}
