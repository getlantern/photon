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
	if err := c.handleStreamData(&wire.StreamFrame{StreamID: id, Data: []byte("a request")}); err != nil {
		t.Fatal(err)
	}
	offset := c.streams.objects[id].send.Offset()
	if n, want := writeFrame(t, c, id), app.streamRoom(cidLen, id, offset); n != want {
		t.Fatal("after a small frame: wrote", n, "want", want)
	}
	// However it sends: here in frames smaller than that request's packet.
	for sent := uint64(0); sent < bulkData; sent += 500 {
		if err := c.handleStreamData(&wire.StreamFrame{StreamID: id, Offset: 9 + sent, Data: make([]byte, 500)}); err != nil {
			t.Fatal(err)
		}
	}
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

// DATAGRAM data counts too, and small requests don't add up over many round
// trips.
func TestStreamPayloadCountsPeerData(t *testing.T) {
	c, app, id := fitTestPath(t)
	for i := range 20 {
		c.notePeerData(1000)
		if c.peerSending() {
			t.Fatal("sending in bulk after request", i)
		}
		writeFrame(t, c, id)
		pn, now := app.space.nextPN, time.Unix(200+int64(i), 0)
		if packet, err := c.nextPacketOnPath(0, now); err != nil || packet == nil {
			t.Fatal(packet, err)
		}
		ack := wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}
		if _, err := app.sent.OnACK(recovery.Application, ack, now.Add(time.Millisecond), 0, 0, true); err != nil {
			t.Fatal(err)
		}
	}
	for range 5 {
		if err := c.dispatchMultipathPacket(&pathPacket{receipt: NewPacket, frames: []wire.Frame{wire.DatagramFrame{Data: make([]byte, 1000)}}}, time.Unix(300, 0)); err != nil {
			t.Fatal(err)
		}
	}
	if !c.peerSending() {
		t.Fatal("5000 bytes of DATAGRAM data in a round trip not counted")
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
