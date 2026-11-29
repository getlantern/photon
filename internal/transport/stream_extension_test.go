package transport

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/wire"
)

// streamItems returns the queued STREAM frame items of stream id, in order.
func streamItems(q []*sendItem, id uint64) []*sendItem {
	var items []*sendItem
	for _, item := range q {
		if f, ok := item.frame.(wire.StreamFrame); ok && f.StreamID == id {
			items = append(items, item)
		}
	}
	return items
}

// readStreamAll reads stream id on c until FIN, failing on anything else.
func readStreamAll(t *testing.T, c *Conn, id uint64) []byte {
	t.Helper()
	var got []byte
	buf := make([]byte, 4096)
	for {
		n, err := c.ReadStream(id, buf)
		got = append(got, buf[:n]...)
		if errors.Is(err, io.EOF) {
			return got
		}
		if err != nil {
			t.Fatal("read", err)
		}
		if n == 0 {
			t.Fatal("stream ended without FIN")
		}
	}
}

// A header, a body and a FIN written before anything is sent share one frame,
// and so one packet, with the accounting of a single frame.
func TestStreamWritesGrowUnsentTailFrame(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		client, server := testPair(t, v, streamParameters())
		drivePair(t, client, server, false, false)
		id, err := client.OpenStream(false)
		if err != nil {
			t.Fatal(err)
		}
		header, body := bytes.Repeat([]byte{'h'}, 16), bytes.Repeat([]byte{'b'}, 1024)
		before := client.queuedBytes
		for _, w := range []struct {
			data []byte
			fin  bool
		}{{header, false}, {body, false}, {nil, true}} {
			if n, err := client.WriteStream(id, w.data, w.fin); n != len(w.data) || err != nil {
				t.Fatal("write", n, err)
			}
		}
		items := streamItems(client.spaces[applicationSpace].queue, id)
		if len(items) != 1 {
			t.Fatal("writes queued", len(items), "frames, want 1")
		}
		f := items[0].frame.(wire.StreamFrame)
		if f.Offset != 0 || !bytes.Equal(f.Data, append(append([]byte{}, header...), body...)) || !f.Fin {
			t.Fatal("grown frame", f.Offset, len(f.Data), f.Fin)
		}
		s := client.streams.objects[id]
		if s.outstandingData != 1 || !s.finQueued || client.queuedBytes-before != len(f.Data)+32 || items[0].bytes != len(f.Data)+32 {
			t.Fatal("accounting", s.outstandingData, s.finQueued, client.queuedBytes-before, items[0].bytes)
		}
		first := client.spaces[applicationSpace].nextPN
		now := time.Unix(100, 0)
		for _, packet := range drain(t, client, now) {
			if err := server.HandleDatagram(packet, now); err != nil {
				t.Fatal(err)
			}
		}
		if pns := sentNumbers(&client.spaces[applicationSpace], first); len(pns) != 1 {
			t.Fatal("grown frame took", len(pns), "packets")
		}
		if got := readStreamAll(t, server, id); !bytes.Equal(got, f.Data) {
			t.Fatal("peer read", len(got), "bytes")
		}
		drivePair(t, client, server, false, false)
		if !s.send.Complete() || client.queuedBytes != 0 {
			t.Fatal("grown frame's ACK did not complete the stream", client.queuedBytes)
		}
	}
}

// Only the stream's own unsent, contiguous tail frame grows, and only when the
// whole write fits it; everything else queues a frame of its own as before.
func TestStreamExtensionLimits(t *testing.T) {
	setup := func(t *testing.T) (*Conn, *Conn, uint64) {
		client, server := testPair(t, wire.Version1, streamParameters())
		drivePair(t, client, server, false, false)
		id, err := client.OpenStream(false)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := client.WriteStream(id, []byte("tail"), false); n != 4 || err != nil {
			t.Fatal(n, err)
		}
		return client, server, id
	}
	frames := func(c *Conn, id uint64) int { return len(streamItems(c.spaces[applicationSpace].queue, id)) }
	t.Run("another stream's frame at the tail", func(t *testing.T) {
		c, _, id := setup(t)
		other, err := c.OpenStream(false)
		if err != nil {
			t.Fatal(err)
		}
		// Four bytes, so the other stream's tail ends at this stream's offset:
		// only the stream check tells them apart.
		if _, err := c.WriteStream(other, []byte("xxxx"), false); err != nil {
			t.Fatal(err)
		}
		if _, err := c.WriteStream(id, []byte("more"), false); err != nil {
			t.Fatal(err)
		}
		if frames(c, id) != 2 {
			t.Fatal("grew a frame that isn't the queue's tail")
		}
	})
	t.Run("tail already sent", func(t *testing.T) {
		c, _, id := setup(t)
		drain(t, c, time.Unix(100, 0))
		if _, err := c.WriteStream(id, []byte("more"), true); err != nil {
			t.Fatal(err)
		}
		if items := streamItems(c.spaces[applicationSpace].queue, id); len(items) != 1 || items[0].frame.(wire.StreamFrame).Offset != 4 {
			t.Fatal("a sent frame grew")
		}
	})
	t.Run("write larger than the tail's room", func(t *testing.T) {
		c, _, id := setup(t)
		big := make([]byte, portableStreamPayload-3)
		if n, err := c.WriteStream(id, big, false); n != len(big) || err != nil {
			t.Fatal("whole write refused", n, err)
		}
		items := streamItems(c.spaces[applicationSpace].queue, id)
		if len(items) != 2 || len(items[0].frame.(wire.StreamFrame).Data) != 4 {
			t.Fatal("grew past one portable packet", len(items))
		}
	})
	t.Run("write filling the tail exactly", func(t *testing.T) {
		c, _, id := setup(t)
		if _, err := c.WriteStream(id, make([]byte, portableStreamPayload-4), false); err != nil {
			t.Fatal(err)
		}
		if frames(c, id) != 1 {
			t.Fatal("a write that fits exactly did not grow the tail")
		}
	})
	t.Run("tail buffer too small to grow in place", func(t *testing.T) {
		// Queued payloads come from 2 KiB pooled buffers, so this is defensive:
		// a tail without spare capacity moves to a bigger buffer, keeping its
		// bytes, and the old one goes back to the cache.
		c, _, id := setup(t)
		q := c.spaces[applicationSpace].queue
		item := q[len(q)-1]
		f := item.frame.(wire.StreamFrame)
		f.Data = append(make([]byte, 0, len(f.Data)), f.Data...)
		item.frame = f
		if n, err := c.WriteStream(id, []byte("more"), true); n != 4 || err != nil {
			t.Fatal(n, err)
		}
		items := streamItems(c.spaces[applicationSpace].queue, id)
		if len(items) != 1 {
			t.Fatal("did not grow", len(items))
		}
		grown := items[0].frame.(wire.StreamFrame)
		if string(grown.Data) != "tailmore" || !grown.Fin || cap(grown.Data) < 8 {
			t.Fatal("moved frame", string(grown.Data), grown.Fin)
		}
	})
	t.Run("split frame at the tail", func(t *testing.T) {
		c, _, id := setup(t)
		q := c.spaces[applicationSpace].queue
		q[len(q)-1].delivery = &streamItemDelivery{}
		if _, err := c.WriteStream(id, []byte("more"), false); err != nil {
			t.Fatal(err)
		}
		if frames(c, id) != 2 {
			t.Fatal("grew a frame carrying split-delivery state")
		}
	})
	t.Run("lost frame requeued at the tail", func(t *testing.T) {
		// A lost frame goes back to the end of the queue. Growing it would let
		// a late ACK of its first packet, which carried fewer bytes, mark the
		// new bytes acknowledged.
		c, _, id := setup(t)
		first := c.spaces[applicationSpace].nextPN
		drain(t, c, time.Unix(100, 0))
		var lost []recovery.Packet
		for _, pn := range sentNumbers(&c.spaces[applicationSpace], first) {
			lost = append(lost, recovery.Packet{Number: pn})
		}
		c.queueLost(applicationSpace, lost)
		if items := streamItems(c.spaces[applicationSpace].queue, id); len(items) != 1 || !items[0].transmitted {
			t.Fatal("lost frame not requeued")
		}
		if _, err := c.WriteStream(id, []byte("more"), false); err != nil {
			t.Fatal(err)
		}
		items := streamItems(c.spaces[applicationSpace].queue, id)
		if len(items) != 2 || string(items[0].frame.(wire.StreamFrame).Data) != "tail" {
			t.Fatal("grew a frame awaiting retransmission")
		}
	})
	t.Run("tail ending elsewhere than the stream's output", func(t *testing.T) {
		// The stream's own unsent frame at the tail, but not its latest: the
		// new bytes don't follow it, so they must not join it.
		c, _, id := setup(t)
		if _, err := c.writeStreamFrame(id, []byte("next"), false); err != nil {
			t.Fatal(err)
		}
		q := c.spaces[applicationSpace].queue
		i, j := len(q)-2, len(q)-1
		q[i], q[j] = q[j], q[i]
		if _, err := c.WriteStream(id, []byte("more"), false); err != nil {
			t.Fatal(err)
		}
		for _, item := range streamItems(c.spaces[applicationSpace].queue, id) {
			if f := item.frame.(wire.StreamFrame); f.Offset == 0 && len(f.Data) != 4 {
				t.Fatal("bytes at offset 8 joined the frame at offset 0")
			}
		}
	})
	t.Run("empty write without FIN", func(t *testing.T) {
		c, _, id := setup(t)
		if n, err := c.WriteStream(id, nil, false); n != 0 || !errors.Is(err, stream.ErrWouldBlock) {
			t.Fatal("empty write", n, err)
		}
		if err := c.check(); err != nil {
			t.Fatal("an empty write failed the connection", err)
		}
		if n, err := c.WriteStream(id, []byte("more"), true); n != 4 || err != nil {
			t.Fatal("connection unusable after an empty write", n, err)
		}
		if len(streamItems(c.spaces[applicationSpace].queue, id)) != 1 {
			t.Fatal("a later write did not grow the tail")
		}
	})
	t.Run("FIN after a sent tail", func(t *testing.T) {
		c, _, id := setup(t)
		drain(t, c, time.Unix(100, 0))
		if _, err := c.WriteStream(id, nil, true); err != nil {
			t.Fatal(err)
		}
		items := streamItems(c.spaces[applicationSpace].queue, id)
		if len(items) != 1 || !items[0].frame.(wire.StreamFrame).Fin || len(items[0].frame.(wire.StreamFrame).Data) != 0 {
			t.Fatal("FIN after a sent frame did not queue alone")
		}
	})
}

// A write that the stream's credit covers only in part doesn't grow the tail:
// the normal path commits the prefix credit allows, as a frame of its own.
func TestStreamExtensionNeedsCreditForWholeWrite(t *testing.T) {
	p := streamParameters()
	p.InitialMaxStreamDataBidiRemote = 10
	client, server := testPair(t, wire.Version1, p)
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := client.WriteStream(id, []byte("tail"), false); n != 4 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := client.WriteStream(id, []byte("12345678"), false); n != 6 || err != nil {
		t.Fatal("partial-credit write", n, err)
	}
	items := streamItems(client.spaces[applicationSpace].queue, id)
	if len(items) != 2 || string(items[0].frame.(wire.StreamFrame).Data) != "tail" || string(items[1].frame.(wire.StreamFrame).Data) != "123456" {
		t.Fatal("partial-credit write grew the tail", len(items))
	}
}

// A peer that gains partial-reset support after a stream's first write (a
// resumed server can) makes the next write reserve reset room, even when that
// write grows the tail.
func TestStreamExtensionReservesResetRoom(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if client.peerResetCapability() {
		t.Skip("the test pair already negotiates partial reset")
	}
	if _, err := client.WriteStream(id, []byte("tail"), false); err != nil {
		t.Fatal(err)
	}
	s := client.streams.objects[id]
	if s.resetReserved || client.reservedResetBytes != 0 {
		t.Fatal("reserved without partial-reset support")
	}
	client.peerParams.ResetStreamAt = true
	if _, err := client.WriteStream(id, []byte("more"), false); err != nil {
		t.Fatal(err)
	}
	if len(streamItems(client.spaces[applicationSpace].queue, id)) != 1 {
		t.Fatal("the second write did not grow the tail")
	}
	if !s.resetReserved || client.reservedResetBytes != partialResetControlCharge {
		t.Fatal("grown write skipped the reset reservation", s.resetReserved, client.reservedResetBytes)
	}
}

// A grown frame lost in flight is retransmitted whole, and the peer reads
// every byte once.
func TestGrownStreamFrameRetransmission(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	want := append(bytes.Repeat([]byte{'h'}, 16), bytes.Repeat([]byte{'b'}, 1024)...)
	for _, w := range [][]byte{want[:16], want[16:]} {
		if _, err := client.WriteStream(id, w, false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.WriteStream(id, nil, true); err != nil {
		t.Fatal(err)
	}
	if lost := drain(t, client, time.Unix(100, 0)); len(lost) != 1 {
		t.Fatal("grown frame took", len(lost), "packets")
	}
	// Those packets are dropped; recovery resends the frame.
	drivePair(t, client, server, false, false)
	if got := readStreamAll(t, server, id); !bytes.Equal(got, want) {
		t.Fatal("peer read", len(got), "bytes after retransmission")
	}
	if !client.streams.objects[id].send.Complete() {
		t.Fatal("retransmitted grown frame not acknowledged")
	}
}

// Multipath connections keep one frame per write.
func TestStreamExtensionSkipsMultipath(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range []string{"a", "b"} {
		if _, err := c.WriteStream(id, []byte(w), false); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(streamItems(c.multipath.paths[0].application.space.queue, id)); n != 2 {
		t.Fatal("multipath writes queued", n, "frames, want 2")
	}
}
