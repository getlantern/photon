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
					f := wire.StreamFrame{StreamID: id, Offset: offset, Data: make([]byte, a.streamPayloadLimit(cidLen, id, offset))}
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

// fitTestPath is a pair whose client c sends on path 1, with packets of 1452.
func fitTestPath(t *testing.T) (c *Conn, app *pathApplication, id uint64) {
	t.Helper()
	c, _ = sendingPathPair(t, wire.Version1)
	app = c.multipath.paths[1].application
	app.validation.state = PathValidated
	app.budget.Validate()
	c.multipath.paths[0].backup = true
	m, _ := newMTUSearch(1452)
	m.confirmed = 1452
	app.mtu = &m
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	return c, app, id
}

// While the peer sends too, full packets leave room for an ACK.
func TestStreamPayloadLeavesRoomForACK(t *testing.T) {
	c, app, id := fitTestPath(t)
	cidLen := c.multipath.paths[1].sendingCIDLen()
	app.space.unackedEliciting = 1
	n, err := c.WriteStream(id, make([]byte, 2000), false)
	if want := app.streamPayloadLimit(cidLen, id, 0) - bundledACKRoom; err != nil || n != want {
		t.Fatal("receiving: wrote", n, err, "want", want)
	}
	app.space.unackedEliciting = 0
	offset := uint64(n)
	n, err = c.WriteStream(id, make([]byte, 2000), false)
	if want := app.streamPayloadLimit(cidLen, id, offset); err != nil || n != want {
		t.Fatal("only sending: wrote", n, err, "want", want)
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
	peer := c.multipath.paths[1].peer
	longer := peer.active[peer.current]
	if len(longer.cid) >= 20 {
		t.Fatal("peer CID already the longest")
	}
	longer.cid = bytes.Repeat([]byte{9}, 20)
	peer.setActive(peer.current, longer)
	if app.streamFits(20, app.space.queue[0].frame.(wire.StreamFrame)) {
		t.Fatal("still fits: nothing to split")
	}
	for i := 0; len(app.space.queue) != 0; i++ {
		packet, err := c.nextPacketOnPathMode(1, 1, time.Unix(100+int64(i), 0), false)
		if err != nil || packet == nil || len(packet) > 1452 {
			t.Fatal("packet", i, len(packet), err)
		}
	}
	got := make([]byte, n)
	sent := 0
	for number, ok := app.space.sent.first(); ok; number, ok = app.space.sent.after(number) {
		if f, ok := app.space.sent.get(number).frame.(wire.StreamFrame); ok {
			sent += copy(got[f.Offset:], f.Data)
		}
	}
	if sent != n || !bytes.Equal(got, data[:n]) {
		t.Fatal("sent", sent, "bytes of", n)
	}
}

// Room for an ACK never takes a frame below the portable payload, which every
// path carries: a write admitted whole goes out in pieces of that size, and
// fails the connection if one falls short.
func TestStreamPayloadACKRoomKeepsPortableChunks(t *testing.T) {
	c, app, id := fitTestPath(t)
	app.mtu.confirmed = minimumQUICMTU
	peer := c.multipath.paths[1].peer
	longest := peer.active[peer.current]
	longest.cid = bytes.Repeat([]byte{9}, 20)
	peer.setActive(peer.current, longest)
	app.space.unackedEliciting = 1
	if err := c.TryWriteStreamAll(id, make([]byte, 3*portableStreamPayload)); err != nil || c.err != nil {
		t.Fatal(err, c.err)
	}
	for _, item := range app.space.queue {
		if n := len(item.frame.(wire.StreamFrame).Data); n != portableStreamPayload {
			t.Errorf("frame of %d, want %d", n, portableStreamPayload)
		}
	}
}
