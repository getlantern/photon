package transport

import (
	"bytes"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// packingPair is a confirmed pair whose client has nothing queued or in
// flight, on the base engine or the path engine with one path.
func packingPair(t *testing.T, paths bool) (client, server *Conn, s *numberSpace, now time.Time) {
	t.Helper()
	client, server, s, now = quietPair(t, paths)
	if paths {
		client.multipath.deletePath(1)
	}
	return client, server, s, now
}

// quietPair is packingPair with two paths on the path engine.
func quietPair(t *testing.T, paths bool) (client, server *Conn, s *numberSpace, now time.Time) {
	t.Helper()
	now = time.Unix(200, 0)
	p := streamParameters()
	p.ResetStreamAt = true
	if paths {
		client, server = sendingPathPair(t, wire.Version1, p)
		s = client.multipath.path(0).application.space
	} else {
		client, server = testPair(t, wire.Version1, p)
		drivePair(t, client, server, false, false)
		s = &client.spaces[applicationSpace]
	}
	for len(s.queue) > 0 {
		if sendPack(t, client, now) == nil {
			t.Fatal("setup output blocked")
		}
	}
	for _, item := range s.sent.items() {
		if !item.acked {
			client.unqueue(retireSendItem(item))
		}
	}
	pruneAcknowledged(s)
	client.retiresOutstanding = nil
	s.clearACK()
	return client, server, s, now
}

func sendPack(t *testing.T, c *Conn, now time.Time) []byte {
	t.Helper()
	var b []byte
	var err error
	if c.multipath != nil {
		b, err = c.nextPacketOnPath(0, now)
	} else {
		b, err = c.NextDatagram(now)
	}
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// lastParts is what the last packet sent carried.
func lastParts(s *numberSpace) []*sendItem {
	var parts []*sendItem
	for pn, item := range s.sent.items() {
		if pn == s.nextPN-1 {
			parts = append(parts, item)
		}
	}
	return parts
}

func bothEngines(t *testing.T, test func(t *testing.T, paths bool)) {
	t.Run("base", func(t *testing.T) { test(t, false) })
	t.Run("path", func(t *testing.T) { test(t, true) })
}

func queueControls(t *testing.T, c *Conn, frames ...wire.Frame) {
	t.Helper()
	for _, f := range frames {
		if err := c.enqueue(applicationSpace, f, 32); err != nil {
			t.Fatal(err)
		}
	}
}

func openWith(t *testing.T, c *Conn, n int) uint64 {
	t.Helper()
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := c.WriteStream(id, bytes.Repeat([]byte{1}, n), false); err != nil || got != n {
		t.Fatal(got, err)
	}
	return id
}

var threeControls = []wire.Frame{wire.MaxDataFrame{Maximum: 1 << 20}, wire.MaxStreamsFrame{Maximum: 50}, wire.DataBlockedFrame{Limit: 9}}

// Queued control frames and one small write leave in one packet, which the
// peer reads whole.
func TestPacketCarriesQueuedFrames(t *testing.T) {
	bothEngines(t, func(t *testing.T, paths bool) {
		c, peer, s, now := packingPair(t, paths)
		queueControls(t, c, threeControls...)
		id := openWith(t, c, 10)
		b := sendPack(t, c, now)
		if parts := lastParts(s); len(parts) != 4 || len(s.queue) != 0 {
			t.Fatal("packet carried", len(parts), "frames, left", len(s.queue))
		}
		for _, item := range lastParts(s) {
			if item.queued || !item.transmitted {
				t.Fatalf("%T not marked sent", item.frame)
			}
		}
		if sendPack(t, c, now) != nil {
			t.Fatal("sent again")
		}
		if paths {
			if err := peer.handleMultipathPacket(b, now); err != nil {
				t.Fatal(err)
			}
		} else if err := peer.HandleDatagram(b, now); err != nil {
			t.Fatal(err)
		}
		if peer.streams.objects[id] == nil {
			t.Fatal("the peer didn't get the stream")
		}
	})
}

// A lost pack queues each of its frames again, and an ACK, late or not,
// completes and releases each once, whatever else delivered some of them.
func TestPackLossAndAcknowledgement(t *testing.T) {
	bothEngines(t, func(t *testing.T, paths bool) {
		c, _, s, now := packingPair(t, paths)
		charged := c.queuedBytes
		queueControls(t, c, threeControls...)
		sendPack(t, c, now)
		parts, first := lastParts(s), s.nextPN-1
		queueLostItems(s, s, []recovery.Packet{{Number: first}})
		if len(s.queue) != 3 {
			t.Fatal("queued again:", len(s.queue))
		}
		// One goes again alone and is delivered: the rest are still owed.
		rest := append([]*sendItem(nil), s.queue[1:]...)
		s.queue = s.queue[:1]
		sendPack(t, c, now)
		completed := map[*sendItem]int{}
		complete := func(item *sendItem) error {
			completed[item]++
			c.unqueue(item.bytes)
			return nil
		}
		ack := func(pn uint64, acked ...recovery.Packet) {
			t.Helper()
			if err := acknowledgeItems(s, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}, acked, complete); err != nil {
				t.Fatal(err)
			}
		}
		second := s.nextPN - 1
		ack(second, recovery.Packet{Number: second})
		if len(completed) != 1 || s.sent.get(first) == nil {
			t.Fatal("completed", len(completed), "frames")
		}
		s.appendQueue(rest...)
		ack(first)
		for _, item := range parts {
			if completed[item] != 1 || !item.acked {
				t.Fatalf("%T completed %d times", item.frame, completed[item])
			}
		}
		if s.sent.get(first) != nil || len(s.untracked) != 0 {
			t.Fatal("the packet stayed in the ledger")
		}
		if c.queuedBytes != charged {
			t.Fatal("send buffer charge left:", c.queuedBytes-charged)
		}
	})
}

// Once other packets have delivered all of a lost pack's frames, its ledger
// entry goes too.
func TestPackDeliveredElsewhereLeavesLedger(t *testing.T) {
	c, _, s, now := packingPair(t, true)
	queueControls(t, c, threeControls...)
	sendPack(t, c, now)
	first := s.nextPN - 1
	queueLostItems(s, s, []recovery.Packet{{Number: first}})
	sendPack(t, c, now)
	second := s.nextPN - 1
	if err := acknowledgeItems(s, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: second, Largest: second}}}, []recovery.Packet{{Number: second}}, func(*sendItem) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if s.sent.len() != 0 || len(s.untracked) != 0 {
		t.Fatal("left in the ledger:", s.sent.len(), len(s.untracked))
	}
}

// What may not share a packet, or wouldn't fit, goes by itself.
func TestPackLimits(t *testing.T) {
	bothEngines(t, func(t *testing.T, paths bool) {
		sizes := func(t *testing.T, c *Conn, s *numberSpace, now time.Time) (counts []int) {
			for len(s.queue) > 0 {
				b := sendPack(t, c, now)
				if b == nil {
					t.Fatal("blocked")
				}
				parts := lastParts(s)
				if len(parts) > 1 && len(b) > minimumQUICMTU {
					t.Fatal("pack of", len(b), "bytes")
				}
				counts = append(counts, len(parts))
			}
			return counts
		}
		check := func(name string, want []int, queue func(t *testing.T, c *Conn)) {
			t.Run(name, func(t *testing.T) {
				c, _, s, now := packingPair(t, paths)
				c.padFullPackets = true
				queue(t, c)
				got := sizes(t, c, s, now)
				if len(got) != len(want) {
					t.Fatal("frames per packet", got, "want", want)
				}
				for i := range got {
					if got[i] != want[i] {
						t.Fatal("frames per packet", got, "want", want)
					}
				}
			})
		}
		check("two streams", []int{2, 1}, func(t *testing.T, c *Conn) {
			queueControls(t, c, threeControls[0])
			openWith(t, c, 10)
			openWith(t, c, 10)
		})
		check("stream first", []int{2, 1}, func(t *testing.T, c *Conn) {
			openWith(t, c, 10)
			queueControls(t, c, threeControls[0])
			openWith(t, c, 10)
		})
		check("large stream", []int{1, 1}, func(t *testing.T, c *Conn) {
			queueControls(t, c, wire.CryptoFrame{Data: make([]byte, 100)})
			openWith(t, c, portableStreamPayload)
		})
		check("ping", []int{1, 1}, func(t *testing.T, c *Conn) {
			queueControls(t, c, wire.PingFrame{}, threeControls[0])
		})
	})
}

// A pack isn't padded to a larger packet size, as a full packet is: a path that
// then refused it would end the connection.
func TestPackStaysWithinMinimumMTU(t *testing.T) {
	c, _, s, now := packingPair(t, true)
	if err := c.startPathMTUSearch(0, 1500); err != nil {
		t.Fatal(err)
	}
	app := c.multipath.path(0).application
	app.mtu.confirmed, app.mtuNextProbe = minimumQUICMTU+20, now.Add(time.Hour)
	c.padFullPackets = true
	queueControls(t, c, threeControls[0])
	openWith(t, c, portableStreamPayload)
	b := sendPack(t, c, now)
	if len(lastParts(s)) != 2 || len(b) < minimumQUICMTU-fullPacketSlack || len(b) > minimumQUICMTU {
		t.Fatal("pack of", len(lastParts(s)), "frames in", len(b), "bytes")
	}
}

// Frames that fit only without company must not wait for room for all.
func TestPackDoesNotHoldBackHead(t *testing.T) {
	c, _, s, now := packingPair(t, true)
	app := c.multipath.path(0).application
	queueControls(t, c, threeControls...)
	app.sent.BytesInFlight = app.congestion.Window() - 35
	if sendPack(t, c, now) == nil || len(lastParts(s)) != 1 {
		t.Fatal("the first frame didn't go alone")
	}
}

// STREAM data doesn't join a packet on a path it may not use yet.
func TestPackOnUnvalidatedPath(t *testing.T) {
	c, _, s, now := packingPair(t, true)
	queueControls(t, c, threeControls[0])
	openWith(t, c, 10)
	app := c.multipath.path(0).application
	app.mtuNeedsValidation, app.validation.state = true, PathValidating
	if sendPack(t, c, now) == nil {
		t.Fatal("no packet")
	}
	if len(s.queue) != 1 || len(lastParts(s)) != 1 {
		t.Fatal("STREAM data sent on a path being validated")
	}
}

// A due ACK goes with queued frames that leave it room, and alone otherwise.
func TestDueACKRidesQueuedFrames(t *testing.T) {
	bothEngines(t, func(t *testing.T, paths bool) {
		for _, full := range []bool{false, true} {
			c, _, s, now := packingPair(t, paths)
			if _, err := s.received.Record(s.received.Expected(), now); err != nil {
				t.Fatal(err)
			}
			s.ackPending = true
			if full {
				openWith(t, c, portableStreamPayload)
			} else {
				queueControls(t, c, threeControls...)
			}
			sendPack(t, c, now)
			if s.ackPending {
				t.Fatal("ACK still owed")
			}
			if carried := len(lastParts(s)); full && carried != 0 || !full && carried != 3 {
				t.Fatal("full", full, "packet carried", carried)
			}
		}
	})
}

// Code that looks for one kind of frame in flight finds it inside a pack.
func TestPackPartsAreFound(t *testing.T) {
	bothEngines(t, func(t *testing.T, paths bool) {
		c, _, s, now := packingPair(t, paths)
		charged := c.queuedBytes
		queueControls(t, c, wire.MaxDataFrame{Maximum: 1 << 20}, wire.RetireConnectionIDFrame{Sequence: 1})
		id := openWith(t, c, 100)
		sendPack(t, c, now)
		if n := len(lastParts(s)); n != 3 {
			t.Fatal("packet carried", n)
		}
		if n := c.countRetirements(0); n != 1 {
			t.Fatal("RETIRE_CONNECTION_IDs in flight:", n)
		}
		plan, err := c.prepareStreamPrefix(id, 50, 0)
		if err != nil || len(plan.items) != 1 {
			t.Fatal("STREAM data to trim not found", err)
		}
		c.retirePathFrames(s, func(f wire.Frame) bool { _, ok := f.(wire.MaxDataFrame); return ok })
		if got := c.queuedBytes - charged; lastParts(s)[0].acked != true || got <= 0 {
			t.Fatal("MAX_DATA not retired", got)
		}
		if got := len(detachItems(s)); got != 2 {
			t.Fatal("left to move to another path:", got)
		}
	})
}

// A due ACK doesn't wait behind a frame that can't leave: it isn't congestion
// controlled.
func TestDueACKPassesBlockedFrames(t *testing.T) {
	bothEngines(t, func(t *testing.T, paths bool) {
		for _, block := range []string{"window", "validation"} {
			c, _, s, now := packingPair(t, paths)
			if _, err := s.received.Record(s.received.Expected(), now); err != nil {
				t.Fatal(err)
			}
			s.ackPending = true
			openWith(t, c, 10)
			switch {
			case block == "window" && paths:
				app := c.multipath.path(0).application
				app.sent.BytesInFlight = app.congestion.Window()
			case block == "window":
				c.recovery.BytesInFlight = c.congestion.Window()
			case paths:
				app := c.multipath.path(0).application
				app.mtuNeedsValidation = true
				app.validation.state = PathValidating
			default:
				c.baseMTUNeedsValidation = true
			}
			if sendPack(t, c, now) == nil || s.ackPending {
				t.Fatal(block, "held the ACK back")
			}
			if len(lastParts(s)) != 0 || len(s.queue) != 1 {
				t.Fatal(block, "didn't hold the data")
			}
		}
	})
}

// The base engine's head goes alone too when its company doesn't fit the window.
func TestBasePackDoesNotHoldBackHead(t *testing.T) {
	c, _, s, now := packingPair(t, false)
	queueControls(t, c, threeControls...)
	c.recovery.BytesInFlight = c.congestion.Window() - 35
	if sendPack(t, c, now) == nil || len(lastParts(s)) != 1 {
		t.Fatal("the first frame didn't go alone")
	}
}

// The STREAM frame that joins is the one priorities choose, not the first queued.
func TestPackTakesUrgentStream(t *testing.T) {
	bothEngines(t, func(t *testing.T, paths bool) {
		c, _, s, now := packingPair(t, paths)
		queueControls(t, c, threeControls[0])
		openWith(t, c, 10)
		urgent := openWith(t, c, 10)
		c.SetStreamPriority(urgent, 0, false)
		sendPack(t, c, now)
		parts := lastParts(s)
		if len(parts) != 2 || parts[1].frame.(wire.StreamFrame).StreamID != urgent {
			t.Fatal("the urgent stream waited")
		}
	})
}

// A pack keeps within the minimum QUIC MTU on a path that carries more.
func TestPackOnLargerPath(t *testing.T) {
	c, _, s, now := packingPair(t, true)
	if err := c.startPathMTUSearch(0, 1500); err != nil {
		t.Fatal(err)
	}
	app := c.multipath.path(0).application
	app.mtu.confirmed, app.mtuNextProbe = 1400, now.Add(time.Hour)
	queueControls(t, c, wire.CryptoFrame{Data: make([]byte, 1000)}, wire.CryptoFrame{Offset: 1000, Data: make([]byte, 250)})
	if b := sendPack(t, c, now); len(b) > minimumQUICMTU || len(lastParts(s)) != 1 {
		t.Fatal("pack of", len(b), "bytes")
	}
}

// A packet joining an open batch carries its head alone, which was sized for it.
func TestNoPackInBatch(t *testing.T) {
	c, _, s, now := packingPair(t, true)
	c.batch.open, c.batch.segment = true, minimumQUICMTU
	queueControls(t, c, threeControls...)
	if sendPack(t, c, now) == nil || len(lastParts(s)) != 1 {
		t.Fatal("packed", len(lastParts(s)), "frames into a batch")
	}
}

// fragmentReceived owes an ACK with n ranges that takes about 3n bytes.
func fragmentReceived(t *testing.T, s *numberSpace, n int, now time.Time) {
	t.Helper()
	first := s.received.Expected() + 100
	for i := range n {
		if _, err := s.received.Record(first+uint64(i)*100, now); err != nil {
			t.Fatal(err)
		}
	}
	s.ackPending = true
}

// A due ACK leaves at once even when the frames it was to ride with can't, or
// turn out to leave it no room.
func TestDueACKGoesAloneWhenItCannotRide(t *testing.T) {
	sentAlone := func(t *testing.T, c *Conn, s *numberSpace, now time.Time) {
		t.Helper()
		queued := len(s.queue)
		if sendPack(t, c, now) == nil || s.ackPending {
			t.Fatal("the ACK was held back")
		}
		if len(lastParts(s)) != 0 || len(s.queue) != queued {
			t.Fatal("the ACK didn't go alone")
		}
	}
	bothEngines(t, func(t *testing.T, paths bool) {
		t.Run("no room", func(t *testing.T) {
			c, _, s, now := packingPair(t, paths)
			fragmentReceived(t, s, 32, now)
			queueControls(t, c, wire.CryptoFrame{Data: make([]byte, 1096)})
			sentAlone(t, c, s, now)
			if sendPack(t, c, now) == nil || len(lastParts(s)) != 1 {
				t.Fatal("the frame didn't follow")
			}
		})
		t.Run("recovery full", func(t *testing.T) {
			c, _, s, now := packingPair(t, paths)
			sent := c.recovery
			if paths {
				sent = c.multipath.path(0).application.sent
			}
			for range maxSentPackets {
				if err := sent.OnSent(recovery.Application, recovery.Packet{Number: s.nextPN, SentAt: now, Bytes: 1, AckEliciting: true, InFlight: true}); err != nil {
					t.Fatal(err)
				}
				s.nextPN++
			}
			fragmentReceived(t, s, 1, now)
			queueControls(t, c, threeControls[0])
			sentAlone(t, c, s, now)
		})
	})
	t.Run("size probe", func(t *testing.T) {
		c, _, s, now := packingPair(t, true)
		if err := c.startPathMTUSearch(0, 1500); err != nil {
			t.Fatal(err)
		}
		app := c.multipath.path(0).application
		app.mtuNextProbe = now
		app.sent.BytesInFlight = app.congestion.Window() - minimumQUICMTU
		fragmentReceived(t, s, 1, now)
		queueControls(t, c, threeControls[0])
		c.queuedWrites = 1 // holds the probe, and what waits behind it
		sentAlone(t, c, s, now)
		c.queuedWrites = 0
	})
}

// A control packet that an ACK brings close to the path's size isn't padded to
// it: the window may not have room, and the path may refuse the larger packet.
func TestControlPacketNotPaddedPastMinimumMTU(t *testing.T) {
	c, _, s, now := packingPair(t, true)
	if err := c.startPathMTUSearch(0, 1500); err != nil {
		t.Fatal(err)
	}
	app := c.multipath.path(0).application
	app.mtu.confirmed, app.mtuNextProbe = minimumQUICMTU+20, now.Add(time.Hour)
	app.sent.BytesInFlight = app.congestion.Window() - minimumQUICMTU
	c.padFullPackets = true
	fragmentReceived(t, s, 12, now)
	queueControls(t, c, wire.CryptoFrame{Data: make([]byte, 1096)})
	b := sendPack(t, c, now)
	if b == nil || len(b) > minimumQUICMTU || s.ackPending || len(lastParts(s)) != 1 {
		t.Fatal("packet of", len(b), "bytes, ACK still owed:", s.ackPending)
	}
}

// A probe resends all that a lost pack carried, though the window is full.
func TestProbeResendsWholePack(t *testing.T) {
	bothEngines(t, func(t *testing.T, paths bool) {
		c, _, s, now := quietPair(t, paths)
		var second *pathCIDState
		if paths {
			second = c.multipath.path(1)
			c.multipath.deletePath(1)
		}
		queueControls(t, c, threeControls...)
		openWith(t, c, 100)
		sendPack(t, c, now)
		sent := lastParts(s)
		if len(sent) != 4 {
			t.Fatal("set up: packed", len(sent))
		}
		if paths {
			c.multipath.setPath(1, second) // opened since
			app := c.multipath.path(0).application
			app.sent.BytesInFlight = app.congestion.Window()
			app.probePending = true
			if err := c.queuePathProbe(0); err != nil {
				t.Fatal(err)
			}
		} else {
			c.recovery.BytesInFlight = c.congestion.Window()
			c.probeAllowance = true
			if err := c.queueProbe(applicationSpace); err != nil {
				t.Fatal(err)
			}
		}
		if sendPack(t, c, now) == nil {
			t.Fatal("no probe")
		}
		again := lastParts(s)
		if len(again) != len(sent) || len(s.queue) != 0 {
			t.Fatal("the probe carried", len(again), "of", len(sent), "and left", len(s.queue))
		}
		for i := range sent {
			if again[i] != sent[i] {
				t.Fatal("not in the order first sent")
			}
		}
	})
}

// With several paths the scheduler decides where data goes: an ACK or a control
// frame leaving on a path takes none along.
func TestDataDoesNotRideOnSeveralPaths(t *testing.T) {
	for _, stream := range []bool{true, false} {
		c, _, s, now := quietPair(t, true)
		if len(c.multipath.paths) < 2 {
			t.Fatal("set up: one path")
		}
		if stream {
			fragmentReceived(t, s, 1, now) // an ACK due, STREAM data first
		} else {
			queueControls(t, c, threeControls[0])
		}
		openWith(t, c, 10)
		if sendPack(t, c, now) == nil || s.ackPending {
			t.Fatal("nothing sent")
		}
		for _, item := range lastParts(s) {
			if _, ok := item.frame.(wire.StreamFrame); ok {
				t.Fatal("STREAM data went along")
			}
		}
		if len(s.queue) != 1 {
			t.Fatal("queue", len(s.queue))
		}
	}
}

// Connection IDs exchanged for paths that aren't open, or a path already given
// up, leave the connection with one, whose ACKs and control frames take data along.
func TestDataRidesBesideUnusedPaths(t *testing.T) {
	for _, unopened := range []bool{true, false} {
		c, _, s, now := quietPair(t, true)
		if unopened {
			c.multipath.path(1).application = nil
		} else if _, err := c.multipath.beginAbandon(1); err != nil {
			t.Fatal(err)
		}
		fragmentReceived(t, s, 1, now)
		openWith(t, c, 10)
		if sendPack(t, c, now) == nil || s.ackPending || len(lastParts(s)) != 1 {
			t.Fatal("the ACK didn't take the data along")
		}
		queueControls(t, c, threeControls[0])
		openWith(t, c, 10)
		if sendPack(t, c, now) == nil || len(lastParts(s)) != 2 {
			t.Fatal("the control frame didn't take the data along")
		}
	}
}

// A probe on one of several paths, which may be dead, takes no new data along.
func TestProbeTakesNoNewData(t *testing.T) {
	c, _, s, now := quietPair(t, true)
	queueControls(t, c, threeControls[0])
	openWith(t, c, 10)
	app := c.multipath.path(0).application
	app.sent.BytesInFlight = app.congestion.Window()
	app.probePending = true
	if sendPack(t, c, now) == nil {
		t.Fatal("no probe")
	}
	if len(lastParts(s)) != 1 || len(s.queue) != 1 {
		t.Fatal("the probe carried", len(lastParts(s)), "frames")
	}
}

// A STREAM frame without a length runs to the end of its packet, so nothing
// shares one with it, wherever it is queued or if its priority puts it first.
func TestPackLengthlessStream(t *testing.T) {
	bothEngines(t, func(t *testing.T, paths bool) {
		for _, where := range []string{"head", "behind", "priority"} {
			c, _, s, now := packingPair(t, paths)
			if where != "head" {
				queueControls(t, c, threeControls[0])
			}
			if where == "priority" {
				openWith(t, c, 10)
				queueControls(t, c, threeControls[1])
			}
			id := openWith(t, c, 10)
			item := s.queue[len(s.queue)-1]
			frame := item.frame.(wire.StreamFrame)
			frame.OmitLength = true
			item.frame = frame
			if where == "priority" {
				c.SetStreamPriority(id, 0, false)
			} else {
				queueControls(t, c, threeControls[2])
			}
			found := false
			for len(s.queue) > 0 {
				if sendPack(t, c, now) == nil {
					t.Fatal(where, "blocked")
				}
				parts := lastParts(s)
				for _, part := range parts {
					if part != item {
						continue
					}
					found = true
					if len(parts) != 1 {
						t.Fatal(where, "shared its packet with", len(parts)-1, "frames")
					}
				}
			}
			if !found {
				t.Fatal(where, "not sent")
			}
		}
	})
}
