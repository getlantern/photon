package transport

import (
	"bytes"
	"io"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// Use real packet sealing, receive dispatch and stream state with a synthetic
// negotiated multipath owner. Inject loss by queuing the original item on path
// one, then acknowledge its retransmission over path zero and its original over
// path one after the payload buffer has been reused by a different stream.
func TestSendBufferCrossPathLateACK(t *testing.T) {
	for _, version := range []wire.Version{wire.Version1, wire.Version2} {
		t.Run(vName(version), func(t *testing.T) {
			client, server := sendingPathPair(t, version)
			now := time.Unix(101, 0)
			for _, c := range []*Conn{client, server} {
				c.multipath.paths[1].application.budget.Validate()
			}
			id, err := client.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			want := bytes.Repeat([]byte{0x41}, 1000)
			if n, err := client.WriteStream(id, want, true); err != nil || n != len(want) {
				t.Fatal(n, err)
			}
			source := client.multipath.paths[0].application.space
			item := source.queue[len(source.queue)-1]
			retained := item.frame.(wire.StreamFrame).Data
			// Bypass pending ACK/control output until this STREAM item is transmitted.
			sendItemOnPath := func(path uint64, target *sendItem) ([]byte, uint64) {
				t.Helper()
				s := client.multipath.paths[path].application.space
				for attempt := 0; attempt < 16; attempt++ {
					pn := s.nextPN
					raw, err := client.nextPacketOnPath(path, now)
					now = now.Add(time.Millisecond)
					if err != nil {
						t.Fatal(err)
					}
					if raw != nil && s.sent.get(pn) == target {
						return raw, pn
					}
				}
				t.Fatal("stream was not transmitted")
				return nil, 0
			}
			original, originalPN := sendItemOnPath(0, item)
			client.multipath.paths[1].application.validation.state = PathValidated
			destination := client.multipath.paths[1].application.space
			queueLostItems(source, destination, []recovery.Packet{{Number: originalPN}})
			retransmission, retransmissionPN := sendItemOnPath(1, item)
			if err := server.handleMultipathPacket(retransmission, now); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(want))
			if n, err := server.ReadStream(id, got); err != io.EOF || n != len(want) || !bytes.Equal(got, want) {
				t.Fatal("retransmission payload", n, err)
			}
			acknowledge := func(named, received, pn, ackPN uint64) {
				t.Helper()
				payload, err := (wire.PathAckFrame{PathID: named, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}}).Append(nil)
				if err != nil {
					t.Fatal(err)
				}
				cid := client.config.LocalCID
				if received != 0 {
					for _, entry := range client.multipath.paths[received].local.active {
						cid = entry.cid
						break
					}
				}
				raw := sealPathPayload(t, server.writeKeys(applicationSpace), cid, uint32(received), ackPN, payload)
				if err := client.handleMultipathPacket(raw, now); err != nil {
					t.Fatal(err)
				}
				now = now.Add(time.Millisecond)
			}
			acknowledge(1, 0, retransmissionPN, 100)
			if !item.acked || item.frame != nil || len(client.sendBuffers) != 1 {
				t.Fatal("cross-path ACK did not recycle completed payload")
			}
			second, err := client.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			fresh := bytes.Repeat([]byte{0x42}, len(want))
			if n, err := client.WriteStream(second, fresh, true); err != nil || n != len(fresh) {
				t.Fatal(n, err)
			}
			freshPath, _ := client.applicationEnqueuePath()
			freshSpace := client.multipath.paths[freshPath].application.space
			next := freshSpace.queue[len(freshSpace.queue)-1]
			nextFrame := next.frame.(wire.StreamFrame)
			if &nextFrame.Data[0] != &retained[0] {
				t.Fatal("test did not reuse original buffer")
			}
			before := client.queuedBytes
			acknowledge(0, 1, originalPN, 100)
			acknowledge(1, 0, retransmissionPN, 101)
			if client.queuedBytes != before || next.acked || len(client.sendBuffers) != 0 || !bytes.Equal(nextFrame.Data, fresh) {
				t.Fatal("late ACK retired or corrupted fresh write")
			}
			// Previously sealed output owns its bytes even after retained input reuse.
			if err := server.handleMultipathPacket(original, now); err != nil {
				t.Fatal("delayed original packet", err)
			}
			raw, _ := sendItemOnPath(freshPath, next)
			if err := server.handleMultipathPacket(raw, now); err != nil {
				t.Fatal(err)
			}
			if n, err := server.ReadStream(second, got); err != io.EOF || n != len(fresh) || !bytes.Equal(got, fresh) {
				t.Fatal("fresh payload after late ACK", n, err)
			}
		})
	}
}

// A PATH_ACK sets the busy send-buffer bound from the connection's flight as
// it starts, across every path: with flight above the floor, the bound is the
// exact sum before the ACK, not after it (which would be a packet smaller) or
// one path's.
func TestPathACKSetsSendCacheBound(t *testing.T) {
	server, app, deliver, _ := settledStreamPair(t)
	zero := server.multipath.paths[0]
	if app.sent.BytesInFlight == 0 || zero == nil || zero.application == nil {
		t.Fatal("fixture: want a packet in flight on path 1, and path 0")
	}
	zero.application.sent.BytesInFlight += 1 << 20
	app.sent.BytesInFlight += 1 << 20
	before := zero.application.sent.BytesInFlight + app.sent.BytesInFlight
	deliver(wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 0, Largest: 0}}}})
	if app.sent.BytesInFlight != 1<<20 {
		t.Fatal("fixture: the ACK left", app.sent.BytesInFlight, "bytes in flight on path 1")
	}
	if server.busySendBufferBytes != int(before) {
		t.Fatal("after the PATH_ACK the busy bound is", server.busySendBufferBytes, "want the flight before it,", before)
	}
}

// basePairWithStream returns a confirmed base-engine pair and a server stream.
func basePairWithStream(t *testing.T) (client, server *Conn, id uint64) {
	t.Helper()
	client, server = testPair(t, wire.Version1, streamParameters())
	if server.multipath != nil {
		t.Fatal("fixture: the pair negotiated the path engine")
	}
	drivePair(t, client, server, false, false)
	id, err := server.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	return client, server, id
}

// On the base engine, an ACK sets the busy bound from the flight as it starts:
// above the floor, exactly the flight before the ACK.
func TestBaseACKSetsSendCacheBound(t *testing.T) {
	client, server, id := basePairWithStream(t)
	if _, err := server.WriteStream(id, make([]byte, 4096), false); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(300, 0)
	for _, b := range drain(t, server, now) {
		if err := client.HandleDatagram(b, now); err != nil {
			t.Fatal(err)
		}
	}
	ackNow(client)
	acks := drain(t, client, now)
	if len(acks) == 0 {
		t.Fatal("fixture: the client sent no ACK")
	}
	server.recovery.BytesInFlight += 2 << 20
	before := server.recovery.BytesInFlight
	for _, b := range acks {
		if err := server.HandleDatagram(b, now); err != nil {
			t.Fatal(err)
		}
	}
	if server.recovery.BytesInFlight >= before {
		t.Fatal("fixture: the ACK acknowledged nothing")
	}
	if server.busySendBufferBytes != int(before) {
		t.Fatal("after the ACK the busy bound is", server.busySendBufferBytes, "want the flight before it,", before)
	}
}

// An ACK that empties the queue trims the cache to the idle bound even when
// its last item has no buffer to recycle, as an empty FIN has none.
func TestACKOfEmptyFINTrimsToIdleBound(t *testing.T) {
	client, server, id := basePairWithStream(t)
	if _, err := server.WriteStream(id, nil, true); err != nil {
		t.Fatal(err)
	}
	if server.queuedBytes == 0 {
		t.Fatal("fixture: the FIN queued nothing")
	}
	for range 256 {
		server.sendBuffers = append(server.sendBuffers, make([]byte, 0, maxCachedSendBufferSize))
		server.cachedSendBufferBytes += maxCachedSendBufferSize
	}
	drivePair(t, client, server, false, false)
	if server.queuedBytes != 0 {
		t.Fatal("fixture: still queued", server.queuedBytes)
	}
	if server.cachedSendBufferBytes > 32<<10 || len(server.sendBuffers) > maxCachedSendBuffers {
		t.Fatal("idle cache holds", len(server.sendBuffers), "buffers,", server.cachedSendBufferBytes, "bytes")
	}
}

// On the path engine too, a PATH_ACK that empties the queue trims the cache
// to the idle bound though its last item, a PING, has no buffer to recycle.
func TestPathACKOfControlFrameTrimsToIdleBound(t *testing.T) {
	server, _, deliver, _ := settledStreamPair(t)
	if server.queuedBytes == 0 {
		t.Fatal("fixture: the PING queued nothing")
	}
	for range 256 {
		server.sendBuffers = append(server.sendBuffers, make([]byte, 0, maxCachedSendBufferSize))
		server.cachedSendBufferBytes += maxCachedSendBufferSize
	}
	deliver(wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 0, Largest: 0}}}})
	if server.queuedBytes != 0 {
		t.Fatal("fixture: still queued", server.queuedBytes)
	}
	if server.cachedSendBufferBytes > 32<<10 || len(server.sendBuffers) > maxCachedSendBuffers {
		t.Fatal("idle cache holds", len(server.sendBuffers), "buffers,", server.cachedSendBufferBytes, "bytes")
	}
}

// On a lone path zero, the default after activation, the flight the busy
// bound reads is path zero's, which is the base engine's own recovery.
func TestMultipathFlightOnLonePathZero(t *testing.T) {
	c, peer := testPair(t, wire.Version1, streamParameters())
	drivePair(t, c, peer, false, false)
	if err := c.activateBasePath(netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.2:444")); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.multipath.only(); !ok {
		t.Fatal("fixture: no lone path zero")
	}
	c.recovery.BytesInFlight = 1 << 20
	if got := c.multipathFlight(); got != 1<<20 {
		t.Fatal("flight on a lone path zero", got, "want", 1<<20)
	}
}

// A local close drops the queue and, with it, the busy cache: the connection
// keeps the idle bound while it waits out its closing period.
func TestCloseTrimsSendBuffersToIdleBound(t *testing.T) {
	_, server, id := basePairWithStream(t)
	if _, err := server.WriteStream(id, make([]byte, 4096), false); err != nil {
		t.Fatal(err)
	}
	for range 256 {
		server.sendBuffers = append(server.sendBuffers, make([]byte, 0, maxCachedSendBufferSize))
		server.cachedSendBufferBytes += maxCachedSendBufferSize
	}
	if err := server.CloseWithError(0, "done", time.Unix(300, 0)); err != nil {
		t.Fatal(err)
	}
	if server.cachedSendBufferBytes > 32<<10 || len(server.sendBuffers) > maxCachedSendBuffers {
		t.Fatal("closing cache holds", len(server.sendBuffers), "buffers,", server.cachedSendBufferBytes, "bytes")
	}
}
