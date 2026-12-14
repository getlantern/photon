package transport

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// batchTestPair is a settled pair whose client c sends full-size 1452-byte
// packets through a client endpoint, as the GSO send pass sees them. Owned,
// the endpoint is address-aware, as every public one is, so c sends through
// the path engine on path zero alone (activateBasePath).
func batchTestPair(t testing.TB, v wire.Version, owned ...bool) (c, peer *Conn, e *ServerEndpoint) {
	t.Helper()
	return batchTestPairWith(t, v, batchParameters(), owned...)
}

func batchParameters() wire.TransportParameters {
	p := streamParameters()
	p.MaxDatagramFrameSize = 65535
	p.InitialMaxData = 1 << 21
	p.InitialMaxStreamDataBidiLocal, p.InitialMaxStreamDataBidiRemote = 1<<20, 1<<20
	return p
}

// batchTestPairWith is batchTestPair with the given transport parameters.
func batchTestPairWith(t testing.TB, v wire.Version, p wire.TransportParameters, owned ...bool) (c, peer *Conn, e *ServerEndpoint) {
	t.Helper()
	c, peer = testPair(t, v, p)
	c.config.InitialPacketSize = 1452
	useNewReno(t, c) // a rejected write mustn't cut the window
	drivePair(t, c, peer, false, false)
	c.padFullPackets = true // as on a GSO socket
	e, err := NewClientEndpoint(c, netip.MustParseAddrPort("127.0.0.1:443"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	if len(owned) != 0 && owned[0] {
		c.config.EnableMigration = true
		if err := e.bindNetworkOwner(netip.MustParseAddrPort("127.0.0.1:5000")); err != nil {
			t.Fatal(err)
		}
		if err := e.networks[c].activate(time.Unix(100, 0)); err != nil {
			t.Fatal(err)
		}
		if c.batchPath() == nil {
			t.Fatal("not on the path engine")
		}
		if c.multipath.paths[0].application.mtu != nil {
			c.multipath.paths[0].application.mtu.upper = 1452
		}
	}
	// A packet-number skip falling due, at random, ends a batch early: keep
	// the next one out of the way of tests that count packets.
	space, _ := batchSpace(c)
	space.skip.period, space.skip.at = pnSkipInitialPeriod, 1<<40
	return c, peer, e
}

// openBatch builds the packet that opens a batch and extends it.
func openBatch(t *testing.T, e *ServerEndpoint, limit int, now time.Time) (*Outbound, []byte, []batchPacket) {
	t.Helper()
	first, err := e.NextDatagram(now)
	if err != nil || first == nil {
		t.Fatal("no packet to open a batch", err)
	}
	if !e.batchable(first) {
		t.Fatal("packet can't open a batch")
	}
	first.Data = bytes.Clone(first.Data)
	batch, packets, err := e.extendBatch(first, limit, nil, nil, nil, now)
	if err != nil {
		t.Fatal(err)
	}
	return first, batch, packets
}

// A batch holds whole segments, each the first packet's size, except a
// shorter last one that ends it; and it stops at its packet limit and at
// maxBatchBytes.
func TestBatchKeys(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload int
		limit   int
		want    int // packets; 0 means up to maxBatchBytes
	}{
		{"short tail", 3*1400 + 300, 64, 4},
		{"packet limit", 64 << 10, 3, 3},
		{"byte limit", 64 << 10, 64, 0},
	} {
		for _, owned := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/owned=%t", tc.name, owned), func(t *testing.T) {
				c, _, e := batchTestPair(t, wire.Version1, owned)
				openWindow(c)
				id, err := c.OpenStream(false)
				if err != nil {
					t.Fatal(err)
				}
				writeQueued(t, c, id, bytes.Repeat([]byte{7}, tc.payload), true)
				first, batch, packets := openBatch(t, e, tc.limit, time.Unix(101, 0))
				segment := len(first.Data)
				want := tc.want
				if want == 0 {
					want = maxBatchBytes / segment
				}
				if len(packets) != want || len(batch) > maxBatchBytes {
					t.Fatal("batch of", len(packets), "packets,", len(batch), "bytes; want", want, "packets of", segment)
				}
				if tc.name != "short tail" && len(batch) != want*segment {
					t.Fatal("a full batch had a short segment:", len(batch), want*segment)
				}
				if tc.name == "short tail" && len(batch)%segment == 0 {
					t.Fatal("no short tail")
				}
				for i, p := range packets {
					if p.number != packets[0].number+uint64(i) {
						t.Fatal("batch numbers not consecutive", packets)
					}
				}
				if c.batch.open {
					t.Fatal("the batch was left open")
				}
			})
		}
	}
}

// A packet that can't join the open batch is declined before anything is
// committed: no packet number, recovery entry or queue change.
func TestBatchDeclines(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*Conn, *batchConstraint)
	}{
		{"larger than the segment", func(_ *Conn, b *batchConstraint) { b.segment = 1000 }},
		{"another ECN marking", func(_ *Conn, b *batchConstraint) { b.ecn = recovery.ECT0 }},
		{"a packet-number skip due", func(c *Conn, _ *batchConstraint) {
			s, _ := batchSpace(c)
			s.skip.period, s.skip.at = pnSkipInitialPeriod, s.nextPN
		}},
		{"a path challenge", func(c *Conn, _ *batchConstraint) {
			challenge := &wire.PathChallengeFrame{Data: [8]byte{1}} // sent before queued data
			if app := c.batchPath(); app != nil {
				app.mtuChallenge = challenge
			} else {
				c.baseMTUChallenge = challenge
			}
		}},
	} {
		for _, owned := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/owned=%t", tc.name, owned), func(t *testing.T) {
				c, _, e := batchTestPair(t, wire.Version1, owned)
				openWindow(c)
				id, err := c.OpenStream(false)
				if err != nil {
					t.Fatal(err)
				}
				writeQueued(t, c, id, bytes.Repeat([]byte{7}, 8000), true)
				now := time.Unix(101, 0)
				first, err := e.NextDatagram(now)
				if err != nil || first == nil || !e.batchable(first) {
					t.Fatal("no batchable packet", err)
				}
				constraint := batchConstraint{open: true, segment: len(first.Data), ecn: first.ECN}
				tc.setup(c, &constraint)
				c.batch = constraint
				s, sent := batchSpace(c)
				next, inFlight, queued, sealed := s.nextPN, sent.BytesInFlight, len(s.queue), c.sealed[applicationSpace]
				data, err := e.nextBatchPacket(c, first, now, nil)
				if err != nil || data != nil || !c.batch.declined {
					t.Fatal("not declined:", len(data), err, c.batch.declined)
				}
				if s.nextPN != next || sent.BytesInFlight != inFlight || len(s.queue) != queued || c.sealed[applicationSpace] != sealed {
					t.Fatal("a declined packet committed state")
				}
				c.batch = batchConstraint{}
				if out, err := e.NextDatagram(now); err != nil || out == nil {
					t.Fatal("the declined packet wasn't sent after the batch", err)
				}
			})
		}
	}
}

// openWindow keeps the congestion window and pacing out of a test.
func openWindow(c *Conn) {
	c.congestion = openController{c.congestion}
	if app := c.batchPath(); app != nil {
		app.congestion = openController{app.congestion}
	}
}

// batchSpace is the packet-number space and recovery a batch of c's uses.
func batchSpace(c *Conn) (*numberSpace, *recovery.Sent) {
	if app := c.batchPath(); app != nil {
		return app.space, app.sent
	}
	return &c.spaces[applicationSpace], c.recovery
}

// A batch rejected with EMSGSIZE is rolled back whole, as rejecting each
// packet alone would: recovery forgets every packet, retransmittable data is
// re-sent at the minimum size once the path is validated, DATAGRAM frames
// are dropped, and nothing else moves.
func TestBatchRollbackOnEMSGSIZE(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		for _, tc := range []struct{ datagram, owned bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
			datagram, owned := tc.datagram, tc.owned
			t.Run(fmt.Sprintf("%x/datagram=%t/owned=%t", v, datagram, owned), func(t *testing.T) {
				c, peer, e := batchTestPair(t, v, owned)
				payload := bytes.Repeat([]byte{43}, 3*1400+300)
				var id uint64
				if datagram {
					for range 3 {
						if err := c.SendDatagram(payload[:1300]); err != nil {
							t.Fatal(err)
						}
					}
				} else {
					var err error
					if id, err = c.OpenStream(false); err != nil {
						t.Fatal(err)
					}
					writeQueued(t, c, id, payload, true)
				}
				now := time.Unix(101, 0)
				s, sent := batchSpace(c)
				congestion := c.congestion
				if app := c.batchPath(); app != nil {
					congestion = app.congestion
				}
				idle, window := c.idle, congestion.Window()
				log := &eventLog{}
				c.qlog = log
				first, _, packets := openBatch(t, e, 64, now)
				if len(packets) < 3 {
					t.Fatal("batch of", len(packets))
				}
				last, sealed := packets[len(packets)-1].number, c.sealed[applicationSpace]
				_, unsentDatagrams := liveQueued(s) // a rejected DATAGRAM mustn't join them
				if owned {
					c.multipath.noteMTUConfirmed(c.batchPath())
					if len(c.multipath.mtuPairs) != 1 {
						t.Fatal("confirmed size not recorded", c.multipath.mtuPairs)
					}
				}
				if !e.rejectBatch(c, packets, len(first.Data), first.idleBefore, c.idleRevision, now) {
					t.Fatal("batch rollback refused")
				}
				if got := lastMetrics(t, log); uint64(got.BytesInFlight) != sent.BytesInFlight {
					t.Fatalf("trace reports %d bytes in flight after the rollback, the ledger %d", got.BytesInFlight, sent.BytesInFlight)
				}
				if c.closed || !mtuFellBack(c) || sent.BytesInFlight != 0 || congestion.Window() != window || c.idle != idle {
					t.Fatal("fallback accounting")
				}
				if s.nextPN != last+1 || c.sealed[applicationSpace] != sealed {
					t.Fatal("send counters rewound")
				}
				if owned && len(c.multipath.mtuPairs) != 0 {
					t.Fatal("the rejected size stayed recorded for the address pair")
				}
				for _, p := range packets {
					if _, err := sent.OnACK(recovery.Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: p.number, Largest: p.number}}}, now, 0, 0, true); !errors.Is(err, recovery.ErrACK) {
						t.Fatal("rejected packet", p.number, "acknowledged:", err)
					}
				}
				if datagram {
					if c.pendingDatagrams != 0 || s.sent.len() != 0 {
						t.Fatal("rejected DATAGRAM frames were kept", c.pendingDatagrams)
					}
					if err := c.SendDatagram([]byte("after fallback")); err != nil {
						t.Fatal(err)
					}
				}
				if owned {
					// The peer's PATH_RESPONSE can't reach the path engine in
					// this harness, so check as the single-packet test does
					// that validation starts at the minimum size, with the
					// stream's data queued again behind it.
					out, err := e.NextDatagram(now.Add(time.Millisecond))
					app := c.batchPath()
					if err != nil || out == nil || len(out.Data) != minimumQUICMTU || app.validation.state != PathValidating {
						t.Fatal("no baseline validation after the rollback", err)
					}
					streams, datagrams := liveQueued(s)
					if datagram {
						unsentDatagrams++ // "after fallback", queued above
					}
					if datagrams != unsentDatagrams || (streams != 0) == datagram {
						t.Fatal("queued after the rollback:", streams, "STREAM,", datagrams, "DATAGRAM; unsent before it", unsentDatagrams)
					}
					return
				}
				for i := 0; i < 60; i++ {
					now = now.Add(time.Millisecond)
					if b, err := peer.NextDatagram(now); err != nil {
						t.Fatal(err)
					} else if b != nil {
						if err := c.HandleDatagram(b, now); err != nil {
							t.Fatal(err)
						}
					}
					out, err := e.NextDatagram(now)
					if err != nil {
						t.Fatal(err)
					}
					if out != nil {
						if len(out.Data) > 1200 {
							t.Fatal("fallback exceeded baseline")
						}
						if err := peer.HandleDatagram(out.Data, now); err != nil {
							t.Fatal(err)
						}
					}
				}
				if mtuFellBack(c) {
					t.Fatal("validation did not finish")
				}
				if datagram {
					got, err := peer.ReceiveDatagram()
					if err != nil || string(got) != "after fallback" || len(peer.datagrams.queue) != 0 {
						t.Fatal("datagram delivery after fallback", string(got), err)
					}
				} else {
					got := make([]byte, len(payload)+1)
					n, err := io.ReadFull(readerFunc(func(b []byte) (int, error) { return peer.ReadStream(id, b) }), got[:len(payload)])
					if n != len(payload) || !bytes.Equal(got[:n], payload) || (err != nil && err != io.EOF) {
						t.Fatal("stream delivery after fallback", n, err)
					}
				}
			})
		}
	}
}

// liveQueued counts the STREAM and DATAGRAM items queued in s, skipping
// dropped ones awaiting the queue's prune.
func liveQueued(s *numberSpace) (streams, datagrams int) {
	for _, item := range s.queue {
		if item.acked {
			continue
		}
		switch item.frame.(type) {
		case wire.StreamFrame:
			streams++
		case wire.DatagramFrame:
			datagrams++
		}
	}
	return streams, datagrams
}

// mtuFellBack reports whether c's path is at the minimum size awaiting
// validation, as a rejected large write leaves it.
func mtuFellBack(c *Conn) bool {
	if app := c.batchPath(); app != nil {
		return app.mtuNeedsValidation && app.packetPayloadLimit() == minimumQUICMTU
	}
	return c.baseMTUNeedsValidation && c.basePacketPayloadLimit() == minimumQUICMTU
}

// A batch rollback refuses, changing nothing, unless the packets are exactly
// the application space's latest.
func TestBatchRollbackRefusesAStaleBatch(t *testing.T) {
	c, _, e := batchTestPair(t, wire.Version1)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, bytes.Repeat([]byte{7}, 8000), false)
	now := time.Unix(101, 0)
	first, _, packets := openBatch(t, e, 3, now)
	if out, err := e.NextDatagram(now); err != nil || out == nil {
		t.Fatal("no packet after the batch", err)
	}
	inFlight := c.recovery.BytesInFlight
	if e.rejectBatch(c, packets, len(first.Data), first.idleBefore, c.idleRevision, now) {
		t.Fatal("rolled back a batch with a packet after it")
	}
	if c.recovery.BytesInFlight != inFlight || c.baseMTUNeedsValidation || c.closed {
		t.Fatal("a refused rollback changed state")
	}
}

// writeQueued queues all of data on stream id, which WriteStream admits a
// piece at a time.
func writeQueued(t *testing.T, c *Conn, id uint64, data []byte, fin bool) {
	t.Helper()
	for len(data) > 0 {
		n, err := c.WriteStream(id, data, fin)
		if err != nil || n == 0 {
			t.Fatal("queued", n, err)
		}
		data = data[n:]
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(b []byte) (int, error) { return f(b) }

// fakeBatchWriter fails segmented writes with each of segmented in turn,
// then succeeds; and single datagrams likewise with datagram.
type fakeBatchWriter struct {
	segmented, datagram []error
	markings            []recovery.ECNMark // of each segmented write
	datagrams           int
	disabled            bool
}

func (w *fakeBatchWriter) writeSegmented(_ []byte, _ int, marking recovery.ECNMark) error {
	w.markings = append(w.markings, marking)
	if len(w.segmented) == 0 {
		return nil
	}
	err := w.segmented[0]
	w.segmented = w.segmented[1:]
	return err
}

func (w *fakeBatchWriter) writeDatagram([]byte, recovery.ECNMark) error {
	w.datagrams++
	if len(w.datagram) == 0 {
		return nil
	}
	err := w.datagram[0]
	w.datagram = w.datagram[1:]
	return err
}

func (w *fakeBatchWriter) disableSegmentation() { w.disabled = true }

// A batch write's failures are handled as each packet's own write failing
// would be: a rejected ECN marking is withdrawn from every packet and the
// batch sent unmarked; a device that can't segment gets the packets one at
// a time; any other failure removes the connection.
func TestWriteBatchFailures(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ecn       bool
		writer    fakeBatchWriter
		ok        bool
		removed   bool
		datagrams int
		skip      bool
	}{
		{name: "sent", writer: fakeBatchWriter{}, ok: true},
		{name: "ECN rejected", ecn: true, writer: fakeBatchWriter{segmented: []error{syscall.EINVAL}}, ok: true, skip: !unsupportedECNError(syscall.EINVAL)},
		{name: "no segmentation", writer: fakeBatchWriter{segmented: []error{syscall.EIO}}, ok: true, datagrams: 4, skip: !gsoUnsupportedError(syscall.EIO)},
		{name: "no segmentation, then a failure", writer: fakeBatchWriter{segmented: []error{syscall.EIO}, datagram: []error{nil, syscall.ENOBUFS}}, removed: true, datagrams: 2, skip: !gsoUnsupportedError(syscall.EIO)},
		{name: "other failure", writer: fakeBatchWriter{segmented: []error{syscall.ENOBUFS}}, removed: true},
	} {
		for _, owned := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/owned=%t", tc.name, owned), func(t *testing.T) {
				if tc.skip {
					t.Skip("not this platform's error")
				}
				c, _, e := batchTestPair(t, wire.Version1, owned)
				openWindow(c)
				_, sent := batchSpace(c)
				if tc.ecn {
					c.config.enableECN = true
					sent.EnableECN()
				}
				id, err := c.OpenStream(false)
				if err != nil {
					t.Fatal(err)
				}
				writeQueued(t, c, id, bytes.Repeat([]byte{7}, 3*1400+300), true)
				now := time.Unix(101, 0)
				first, batch, packets := openBatch(t, e, 64, now)
				if len(packets) != 4 {
					t.Fatal("batch of", len(packets))
				}
				if tc.ecn && first.ECN != recovery.ECT0 {
					t.Fatal("batch not marked", first.ECN)
				}
				w := tc.writer
				if got := e.writeBatch(&w, first, batch, len(first.Data), packets, now); got != tc.ok {
					t.Fatal("write reported", got)
				}
				if c.closed != tc.removed {
					t.Fatal("connection removed:", c.closed)
				}
				if w.datagrams != tc.datagrams || w.disabled != (tc.datagrams != 0) {
					t.Fatal("single datagrams", w.datagrams, "segmentation disabled", w.disabled)
				}
				if tc.ecn {
					if len(w.markings) != 2 || w.markings[1] != recovery.NotECT || sent.ECNState() != recovery.ECNFailed {
						t.Fatal("ECN fallback", w.markings, sent.ECNState())
					}
					if marked := sent.ECNSent(recovery.Application); marked != [2]uint64{} {
						t.Fatal("the batch's markings are still counted", marked)
					}
				}
			})
		}
	}
}

// Padding a full-size packet for a batch goes ahead of its frames, so a
// last frame that runs to the end of the packet, as a DATAGRAM frame without
// a length does, keeps its own bytes.
func TestFullPacketPaddingKeepsDatagrams(t *testing.T) {
	c, peer, e := batchTestPair(t, wire.Version1)
	payload := bytes.Repeat([]byte{81}, 1452-60)
	if err := c.SendDatagram(payload); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(101, 0)
	out, err := e.NextDatagram(now)
	if err != nil || out == nil || len(out.Data) != 1452 {
		t.Fatal("packet not padded to the limit", err)
	}
	if err := peer.HandleDatagram(out.Data, now); err != nil {
		t.Fatal(err)
	}
	got, err := peer.ReceiveDatagram()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatal("datagram changed by padding:", len(got), len(payload), err)
	}
}

// An ACK-only packet's rollback description records its ACK, as a bundled
// ACK's does, so a rejected batch whose tail it is owes the ACK again.
func TestBatchPacketRecordsAnACKOnlyPacket(t *testing.T) {
	for _, owned := range []bool{false, true} {
		t.Run(fmt.Sprintf("owned=%t", owned), func(t *testing.T) {
			c, peer, e := batchTestPair(t, wire.Version1, owned)
			now := time.Unix(101, 0)
			if err := peer.enqueue(applicationSpace, wire.PingFrame{}, 1); err != nil {
				t.Fatal(err)
			}
			b, err := peer.NextDatagram(now)
			if err != nil || b == nil {
				t.Fatal("no PING", err)
			}
			if err := c.HandleDatagram(b, now); err != nil {
				t.Fatal(err)
			}
			s, _ := batchSpace(c)
			s.ackPending = true // owe it now, not at the ACK delay
			// The first ACK of packets the peer sent in a phase it updated
			// to: sending it marks the phase acknowledged.
			k := &c.applicationKeys
			k.ackSent, k.updated, k.awaitingRead = false, true, false
			k.keyPhaseNumbers.haveFirst, k.keyPhaseNumbers.first = true, 0
			out, err := e.NextDatagram(now)
			if err != nil || out == nil {
				t.Fatal("no ACK", err)
			}
			// ackSent is the key phase's state before the packet, which a
			// rollback restores.
			if p := c.lastBatchPacket(); p.item != nil || !p.ack || p.ackSent || !c.applicationKeys.ackSent {
				t.Fatal("ACK-only packet described as", p, "key phase acknowledged", c.applicationKeys.ackSent)
			}
		})
	}
}

// A full packet's PADDING follows a last STREAM frame that carries its
// length, leaving the frame where it was, and goes ahead of one that runs to
// the end of the packet. Either way the payload decodes to the same frame and
// PADDING only.
func TestPadFullPacketPlacement(t *testing.T) {
	data := bytes.Repeat([]byte{7}, 100)
	for _, omit := range []bool{false, true} {
		f := wire.StreamFrame{StreamID: 4, Offset: 9, Data: data, OmitLength: omit}
		payload, err := f.Append(make([]byte, 0, 256))
		if err != nil {
			t.Fatal(err)
		}
		frames := len(payload)
		start := &payload[0]
		padded, size := padFullPacket(payload, 1000, 1030, f)
		if size != 1030 || len(padded) != frames+30 {
			t.Fatal("padded to", size, "with", len(padded), "payload bytes")
		}
		var got []wire.Frame
		for b := padded; len(b) > 0; {
			frame, n, err := wire.ConsumeFrame(b)
			if err != nil {
				t.Fatal("omit", omit, err)
			}
			got = append(got, frame)
			b = b[n:]
		}
		var stream *wire.StreamFrame
		for _, frame := range got {
			switch x := frame.(type) {
			case wire.StreamFrame:
				if stream != nil {
					t.Fatal("two STREAM frames")
				}
				stream = &x
			case wire.PaddingFrame:
			default:
				t.Fatalf("unexpected frame %T", frame)
			}
		}
		if stream == nil || stream.StreamID != 4 || stream.Offset != 9 || !bytes.Equal(stream.Data, data) {
			t.Fatal("omit", omit, "the STREAM frame didn't survive padding:", stream)
		}
		inPlace := &padded[0] == start && padded[0] != 0
		if inPlace == omit {
			t.Fatal("omit", omit, "frame left in place:", inPlace)
		}
	}
}
