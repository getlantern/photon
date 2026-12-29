package transport

import (
	"bytes"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// reinjectPair is a sending pair with validated paths 0 and 1 whose smoothed
// RTTs are fast and slow, and a stream whose data was queued on path 1 and
// sent there; nothing else is queued. It returns the stream and the data.
func reinjectPair(t *testing.T, fast, slow time.Duration) (*Conn, *Conn, uint64, []byte, time.Time) {
	t.Helper()
	c, peer := sendingPathPair(t, wire.Version1)
	for _, conn := range []*Conn{c, peer} {
		for _, id := range []uint64{0, 1} {
			a := conn.multipath.paths[id].application
			a.budget.Validate()
			a.validation.state = PathValidated
			a.space.ackPending = false
		}
	}
	setRTT(c.multipath.paths[0].application, fast)
	setRTT(c.multipath.paths[1].application, slow)
	// Queue the data on path 1: new data goes to an available path first.
	c.multipath.paths[0].backup = true
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("data a slow path took at the end of the transfer")
	if n, err := c.WriteStream(id, data, true); err != nil || n != len(data) {
		t.Fatal(n, err)
	}
	c.multipath.paths[0].backup = false
	now := time.Unix(101, 0)
	// Path 1 sends its own queue; the scheduler would have path 0 borrow it.
	if b, err := c.nextPacketOnPath(1, now); err != nil || b == nil {
		t.Fatal("slow path send", err)
	}
	return c, peer, id, data, now
}

// A new path whose first RTT sample was too high still resends the tail.
func TestTailReinjectionAfterBadFirstSample(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 90*time.Millisecond)
	rtt := &c.multipath.paths[0].application.sent.RTT
	*rtt = recovery.NewRTT()
	rtt.Update(125*time.Millisecond, 0, 0, true)
	rtt.Update(50*time.Millisecond, 0, 0, true)
	if path, b, err := c.nextMultipathPacket(now.Add(time.Millisecond)); err != nil || b == nil || path != 0 {
		t.Fatal("no reinjection on the faster path", path, err)
	}
}

// At the tail, a faster path resends the data a slower one still has in
// flight, once; the peer reads it from the faster copy, and the copy
// acknowledged first completes the stream, so a later loss of the other
// queues nothing.
func TestTailReinjectionOnFasterPath(t *testing.T) {
	c, peer, id, data, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	now = now.Add(time.Millisecond)
	path, b, err := c.nextMultipathPacket(now)
	if err != nil || b == nil || path != 0 {
		t.Fatal("no reinjection on the faster path", path, err)
	}
	if _, again, err := c.nextMultipathPacket(now); err != nil || again != nil {
		t.Fatal("reinjected twice", err)
	}
	if err := peer.handleMultipathPacket(b, now); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(data))
	if n, err := peer.ReadStream(id, got); n != len(data) || !bytes.Equal(got, data) {
		t.Fatal("peer read", n, err)
	}
	ackNow(peer)
	now = now.Add(time.Millisecond)
	_, ack, err := peer.nextMultipathPacket(now)
	if err != nil || ack == nil {
		t.Fatal("ACK", err)
	}
	if err := c.handleMultipathPacket(ack, now); err != nil {
		t.Fatal(err)
	}
	if err := c.StreamAcknowledged(id); err != nil {
		t.Fatal("stream not completed by the reinjected copy", err)
	}
	slow := c.multipath.paths[1].application
	number, ok := slow.space.sent.first()
	if !ok {
		t.Fatal("the slow path's original isn't in flight")
	}
	c.requeuePathLoss(1, slow, []recovery.Packet{{Number: number}})
	for _, path := range []uint64{0, 1} {
		if q := c.multipath.paths[path].application.space.queue; len(q) != 0 {
			t.Fatal("a completed item queued again on path", path)
		}
	}
}

// Paths whose RTTs are equal don't reinject: neither copy would arrive
// first.
func TestTailReinjectionNeedsFasterPath(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, 20*time.Millisecond, 20*time.Millisecond)
	if path, b, err := c.nextMultipathPacket(now.Add(time.Millisecond)); err != nil || b != nil {
		t.Fatal("reinjected between equal paths", path, err)
	}
}

// Data the slower path declared lost was queued again already, so it isn't
// reinjected as well.
func TestTailReinjectionSkipsLostPackets(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	slow := c.multipath.paths[1].application
	number, _ := slow.space.sent.first()
	noteUntracked(slow.space, []recovery.Packet{{Number: number}})
	if path, b, err := c.nextMultipathPacket(now.Add(time.Millisecond)); err != nil || b != nil {
		t.Fatal("reinjected a lost packet", path, err)
	}
}

// Data whose original would arrive before a copy sent now isn't reinjected.
func TestTailReinjectionLeavesDataAboutToArrive(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	// Sent 30 ms ago over a 25 ms one-way path; a copy would take 0.5 ms.
	if path, b, err := c.nextMultipathPacket(now.Add(30 * time.Millisecond)); err != nil || b != nil {
		t.Fatal("reinjected data about to arrive", path, err)
	}
}

// The first loss of either copy queues nothing, the other being in flight;
// the second queues the data again.
func TestTailReinjectionFirstLossQueuesNothing(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	if path, b, err := c.nextMultipathPacket(now.Add(time.Millisecond)); err != nil || b == nil || path != 0 {
		t.Fatal("no reinjection", path, err)
	}
	queued := func() int {
		return len(c.multipath.paths[0].application.space.queue) + len(c.multipath.paths[1].application.space.queue)
	}
	slow, fast := c.multipath.paths[1].application, c.multipath.paths[0].application
	original, _ := slow.space.sent.first()
	c.requeuePathLoss(1, slow, []recovery.Packet{{Number: original}})
	if n := queued(); n != 0 {
		t.Fatal("queued while the reinjected copy is in flight", n)
	}
	copyNumber, _ := fast.space.sent.first()
	c.requeuePathLoss(0, fast, []recovery.Packet{{Number: copyNumber}})
	if n := queued(); n != 1 {
		t.Fatal("not queued once both copies were lost", n)
	}
}

// A path abandoned with a copy no longer has it in flight: data it moves
// to a survivor is queued to be sent again, so a later loss there queues
// it again rather than counting on the abandoned copy.
func TestTailReinjectionAbandonedPathCopyIsGone(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	if path, b, err := c.nextMultipathPacket(now.Add(time.Millisecond)); err != nil || b == nil || path != 0 {
		t.Fatal("no reinjection", path, err)
	}
	fast := c.multipath.paths[0].application
	reinjected, _ := fast.space.sent.first()
	c.evacuatePathTo(1, 0)
	if len(fast.space.queue) != 1 {
		t.Fatal("the abandoned path's data wasn't moved", len(fast.space.queue))
	}
	// The reinjected copy is lost while the data waits; then the copy sent
	// from the queue is lost too.
	c.requeuePathLoss(0, fast, []recovery.Packet{{Number: reinjected}})
	if b, err := c.nextPacketOnPath(0, now.Add(2*time.Millisecond)); err != nil || b == nil {
		t.Fatal("resend", err)
	}
	resent, ok := fast.space.sent.after(reinjected)
	if !ok {
		t.Fatal("no resent packet")
	}
	c.requeuePathLoss(0, fast, []recovery.Packet{{Number: resent}})
	if len(fast.space.queue) != 1 {
		t.Fatal("data with no copy left in flight wasn't queued again", len(fast.space.queue))
	}
}

// Data already reinjected isn't reinjected again from the path its copy is
// on, were that path slower than another (here the two paths swap RTTs).
func TestTailReinjectionOnceAcrossPaths(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	if path, b, err := c.nextMultipathPacket(now.Add(time.Millisecond)); err != nil || b == nil || path != 0 {
		t.Fatal("no reinjection", path, err)
	}
	fast := c.multipath.paths[0].application
	number, _ := fast.space.sent.first()
	var item *sendItem
	visitSendLeaves(fast.space.sent.get(number), func(i *sendItem) bool { item = i; return true })
	if item == nil || !item.reinjected {
		t.Fatal("reinjected item not marked")
	}
	// Were path 0 itself a slower source for an even faster path, its copy
	// would be passed over.
	setRTT(c.multipath.paths[1].application, time.Microsecond)
	setRTT(c.multipath.paths[0].application, 50*time.Millisecond)
	fast.reinjectFrom = nil
	if path, b, err := c.nextMultipathPacket(now.Add(2 * time.Millisecond)); err != nil || b != nil {
		t.Fatal("reinjected a copy again", path, err)
	}
}

// A path without an RTT sample isn't a source: its initial estimate would
// make a fast new path's first flight look late.
func TestTailReinjectionNeedsSampledSource(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	slow := &c.multipath.paths[1].application.sent.RTT
	slow.Sampled, slow.Smoothed = false, 333*time.Millisecond
	if path, b, err := c.nextMultipathPacket(now.Add(time.Millisecond)); err != nil || b != nil {
		t.Fatal("reinjected from an unsampled path", path, err)
	}
}

// A probe of reinjected data is a copy of its own: once it is the only copy
// left, its loss queues the data again.
func TestTailReinjectionProbeClearsMark(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	if path, b, err := c.nextMultipathPacket(now.Add(time.Millisecond)); err != nil || b == nil || path != 0 {
		t.Fatal("no reinjection", path, err)
	}
	slow, fast := c.multipath.paths[1].application, c.multipath.paths[0].application
	original, _ := slow.space.sent.first()
	copyNumber, _ := fast.space.sent.first()
	if err := c.queuePathProbe(0); err != nil || len(fast.space.queue) != 1 {
		t.Fatal("no probe queued", err, len(fast.space.queue))
	}
	// Both earlier copies are lost while the probe waits; queued, it isn't
	// queued again.
	c.requeuePathLoss(1, slow, []recovery.Packet{{Number: original}})
	c.requeuePathLoss(0, fast, []recovery.Packet{{Number: copyNumber}})
	if b, err := c.nextPacketOnPath(0, now.Add(2*time.Millisecond)); err != nil || b == nil || len(fast.space.queue) != 0 {
		t.Fatal("probe not sent", err)
	}
	probe, ok := fast.space.sent.after(copyNumber)
	if !ok {
		t.Fatal("probe not tracked")
	}
	c.requeuePathLoss(0, fast, []recovery.Packet{{Number: probe}})
	if n := len(fast.space.queue) + len(slow.space.queue); n != 1 {
		t.Fatal("the last copy's loss queued nothing", n)
	}
}

// A send-time split and a trim of the prefix keep the reinjected mark on the
// items that replace the reinjected one.
func TestTailReinjectionMarkSurvivesSplitAndTrim(t *testing.T) {
	root := &sendItem{frame: wire.StreamFrame{StreamID: 0, Data: make([]byte, 2500), Fin: true}, queued: true, bytes: 2532, reinjected: true}
	c := &Conn{queuedBytes: root.bytes}
	s := &numberSpace{queue: []*sendItem{root}}
	if err := c.splitQueuedStream(s, 0, 1140); err != nil {
		t.Fatal(err)
	}
	for _, item := range s.queue {
		if !item.reinjected {
			t.Fatal("split child lost the mark")
		}
	}
	trimmed := &sendItem{frame: wire.StreamFrame{StreamID: 0, Data: make([]byte, 100), Fin: true}, reinjected: true}
	plan, err := prepareStreamItemPrefix(trimmed, 50)
	if err != nil || plan == nil || len(plan.changes) != 1 || plan.changes[0].fresh == nil {
		t.Fatal("no trim planned", err)
	}
	if !plan.changes[0].fresh.reinjected {
		t.Fatal("trimmed item lost the mark")
	}
}

// When the reinjected copy isn't sent, only it leaves the target's queue.
func TestRemoveQueuedKeepsOthers(t *testing.T) {
	a, b, x := &sendItem{}, &sendItem{}, &sendItem{}
	s := &numberSpace{queue: []*sendItem{a, x, b}}
	s.removeQueued(x)
	if len(s.queue) != 2 || s.queue[0] != a || s.queue[1] != b || s.queue[:3][2] != nil {
		t.Fatal("removeQueued", s.queue)
	}
}

// addValidatedPath gives both ends of a sendingPathPair path id, validated.
func addValidatedPath(t *testing.T, c, peer *Conn, id uint64, rtt time.Duration) {
	t.Helper()
	for _, conn := range []*Conn{c, peer} {
		if _, err := conn.multipath.issue(id); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.multipath.application(id); err != nil {
			t.Fatal(err)
		}
	}
	for _, pair := range [][2]*Conn{{c, peer}, {peer, c}} {
		for seq, cid := range pair[0].multipath.paths[id].local.active {
			f := wire.PathNewConnectionIDFrame{PathID: id, NewConnectionIDFrame: wire.NewConnectionIDFrame{Sequence: seq, ConnectionID: cid.cid, StatelessResetToken: cid.token}}
			if _, err := pair[1].multipath.receiveNew(f); err != nil {
				t.Fatal(err)
			}
			pair[0].multipath.markSent(id, seq)
		}
	}
	for _, conn := range []*Conn{c, peer} {
		a := conn.multipath.paths[id].application
		a.budget.Validate()
		a.validation.state = PathValidated
		a.space.ackPending = false
	}
	rttState := &c.multipath.paths[id].application.sent.RTT
	rttState.Sampled, rttState.Smoothed = true, rtt
}

// Whether a packet qualifies depends on the target: one a middle path
// rejects, because its own copy wouldn't arrive first, the fastest path
// still reinjects.
func TestTailReinjectionCursorPerTarget(t *testing.T) {
	c, peer, _, _, sent := reinjectPair(t, time.Millisecond, 100*time.Millisecond)
	addValidatedPath(t, c, peer, 2, 60*time.Millisecond)
	// 30 ms on, a copy from path 2 would arrive 60 ms after the original
	// left, after it (50 ms); one from path 0 at 31 ms, before.
	now := sent.Add(30 * time.Millisecond)
	ids := []uint64{0, 1, 2}
	if b, err := c.nextReinjectedData(2, ids, now); err != nil || b != nil {
		t.Fatal("the middle path reinjected data that arrives first anyway", err)
	}
	if b, err := c.nextReinjectedData(0, ids, now); err != nil || b == nil {
		t.Fatal("the middle path's rejection kept the fastest from reinjecting", err)
	}
}

// A reinjection the pacer holds keeps its retry deadline through the
// discovery pass that follows it.
func TestTailReinjectionPacedKeepsDeadline(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	now = now.Add(time.Millisecond)
	fast := c.multipath.paths[0].application
	// A finished search: discovery has nothing to send, and sets no
	// deadline of its own.
	search, err := newMTUSearch(1500)
	if err != nil {
		t.Fatal(err)
	}
	search.fixed = true
	fast.mtu = &search
	fast.pacer.Delay(now, fast.congestion.Window(), fast.sent.RTT.Smoothed, 1200)
	fast.pacer.Sent(int(fast.congestion.Window()) * 2)
	if path, b, err := c.nextMultipathPacket(now); err != nil || b != nil {
		t.Fatal("sent while paced", path, err)
	}
	if fast.pacingAt.IsZero() || !fast.pacingAt.After(now) {
		t.Fatal("paced reinjection lost its deadline", fast.pacingAt)
	}
}

// So does data the pacer holds while the faster path borrows it from a
// slower path that can't send, when nothing after sets the deadline again.
func TestTailReinjectionPacedBorrowKeepsDeadline(t *testing.T) {
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	now = now.Add(time.Millisecond)
	fast, slow := c.multipath.paths[0].application, c.multipath.paths[1].application
	c.multipath.paths[0].backup = true
	id2, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.WriteStream(id2, []byte("more data queued on the slow path"), true); err != nil {
		t.Fatal(err)
	}
	c.multipath.paths[0].backup = false
	if len(slow.space.queue) == 0 {
		t.Fatal("nothing queued on the slow path")
	}
	slow.sent.BytesInFlight = slow.congestion.Window() // can't send its own
	// No reinjection to set the deadline again: only the borrowing does.
	fast.sent.RTT.Sampled = false
	search, err := newMTUSearch(1500)
	if err != nil {
		t.Fatal(err)
	}
	search.fixed = true
	fast.mtu = &search
	fast.pacer.Delay(now, fast.congestion.Window(), fast.sent.RTT.Smoothed, 1200)
	fast.pacer.Sent(int(fast.congestion.Window()) * 2)
	if path, b, err := c.nextMultipathPacket(now); err != nil || b != nil {
		t.Fatal("sent while paced or blocked", path, err)
	}
	if fast.pacingAt.IsZero() || !fast.pacingAt.After(now) {
		t.Fatal("paced borrowing lost its deadline", fast.pacingAt)
	}
}

// A reinjection the congestion window holds doesn't erase the deadline of
// data the pacer held while borrowing it: the borrowed packet is small
// enough for the window, the reinjected one isn't.
func TestTailReinjectionBlockedKeepsBorrowDeadline(t *testing.T) {
	const room = 60 // fits the borrowed packet (about 40 bytes), not the reinjected one
	c, _, _, _, now := reinjectPair(t, time.Millisecond, 50*time.Millisecond)
	now = now.Add(time.Millisecond)
	fast, slow := c.multipath.paths[0].application, c.multipath.paths[1].application
	c.multipath.paths[0].backup = true
	id2, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.WriteStream(id2, []byte("x"), true); err != nil {
		t.Fatal(err)
	}
	c.multipath.paths[0].backup = false
	slow.sent.BytesInFlight = slow.congestion.Window()
	search, err := newMTUSearch(1500)
	if err != nil {
		t.Fatal(err)
	}
	search.fixed = true
	fast.mtu = &search
	fast.pacer.Delay(now, fast.congestion.Window(), fast.sent.RTT.Smoothed, 1200)
	fast.pacer.Sent(int(fast.congestion.Window()) * 2)
	fast.sent.BytesInFlight = fast.congestion.Window() - uint64(room)
	if path, b, err := c.nextMultipathPacket(now); err != nil || b != nil {
		t.Fatal("sent while paced or blocked", path, err)
	}
	if fast.pacingAt.IsZero() || !fast.pacingAt.After(now) {
		t.Fatal("blocked reinjection erased the borrowed data's deadline", fast.pacingAt)
	}
}

// The fastest path passes over data a middle path reinjected; once the
// middle path's copy is lost, the original is the only copy in flight, and
// the fastest path reinjects it.
func TestTailReinjectionSurvivorReconsidered(t *testing.T) {
	c, peer, _, _, sent := reinjectPair(t, time.Millisecond, 100*time.Millisecond)
	addValidatedPath(t, c, peer, 2, 20*time.Millisecond)
	now := sent.Add(time.Millisecond)
	ids := []uint64{0, 1, 2}
	if b, err := c.nextReinjectedData(2, ids, now); err != nil || b == nil {
		t.Fatal("no reinjection on the middle path", err)
	}
	if b, err := c.nextReinjectedData(0, ids, now); err != nil || b != nil {
		t.Fatal("reinjected data with two copies in flight", err)
	}
	middle := c.multipath.paths[2].application
	copyNumber, _ := middle.space.sent.first()
	c.requeuePathLoss(2, middle, []recovery.Packet{{Number: copyNumber}})
	if b, err := c.nextReinjectedData(0, ids, now.Add(time.Millisecond)); err != nil || b == nil {
		t.Fatal("the surviving original wasn't reinjected", err)
	}
}

// So does moving the middle path's output off it once it is silent.
func TestTailReinjectionSurvivorAfterRescue(t *testing.T) {
	c, peer, _, _, sent := reinjectPair(t, time.Millisecond, 100*time.Millisecond)
	addValidatedPath(t, c, peer, 2, 20*time.Millisecond)
	now := sent.Add(time.Millisecond)
	ids := []uint64{0, 1, 2}
	if b, err := c.nextReinjectedData(2, ids, now); err != nil || b == nil {
		t.Fatal("no reinjection on the middle path", err)
	}
	if b, err := c.nextReinjectedData(0, ids, now); err != nil || b != nil {
		t.Fatal("reinjected data with two copies in flight", err)
	}
	*c.multipath.paths[2].application.timer = silentTimer(t)
	c.rescueSilentPaths(time.Unix(101, 0))
	if b, err := c.nextReinjectedData(0, ids, now.Add(time.Millisecond)); err != nil || b == nil {
		t.Fatal("the surviving original wasn't reinjected", err)
	}
}

// A copy on a path that is held up isn't relied on: a third path gets one.
func TestRescueDistrustsCopyOnHeldUpPath(t *testing.T) {
	for _, moving := range []bool{false, true} {
		c, peer, _, _, sent := reinjectPair(t, time.Millisecond, 100*time.Millisecond)
		addValidatedPath(t, c, peer, 2, 20*time.Millisecond)
		if b, err := c.nextReinjectedData(0, []uint64{0, 1, 2}, sent.Add(time.Millisecond)); err != nil || b == nil {
			t.Fatal("no reinjection on the fastest path", err)
		}
		if moving {
			c.multipath.paths[0].application.localMigrations = []*migrationCandidate{{validation: pathValidation{state: PathValidating}}}
		}
		*c.multipath.paths[1].application.timer = silentTimer(t)
		copied, uncopied := 0, 0
		for _, item := range c.multipath.paths[1].application.space.sent.all() {
			visitSendLeaves(item, func(part *sendItem) bool {
				if _, ok := part.frame.(wire.StreamFrame); ok && part.reinjected {
					copied++
				} else if ok {
					uncopied++
				}
				return false
			})
		}
		if copied != 1 {
			t.Fatal("setup: reinjected items:", copied)
		}
		want := uncopied
		if moving {
			want += copied
		}
		c.rescueSilentPaths(time.Unix(101, 0))
		fast, _, _ := queuedKinds(c.multipath.paths[0].application)
		third, _, _ := queuedKinds(c.multipath.paths[2].application)
		if fast+third != want {
			t.Fatalf("moving=%v: %d items queued, want %d", moving, fast+third, want)
		}
	}
}

// Data moved off a silent path isn't reinjected from there once it answers.
func TestNoTailReinjectionOfMovedData(t *testing.T) {
	c, _, _, _, sent := reinjectPair(t, time.Millisecond, 100*time.Millisecond)
	now := sent.Add(time.Millisecond)
	slow := c.multipath.paths[1].application
	timer := *slow.timer
	*slow.timer = silentTimer(t)
	c.rescueSilentPaths(time.Unix(101, 0))
	if data, _, _ := queuedKinds(c.multipath.paths[0].application); data == 0 {
		t.Fatal("nothing moved")
	}
	sendQueued(t, c, 0, now)
	*slow.timer = timer
	if b, err := c.nextReinjectedData(0, []uint64{0, 1}, now); err != nil || b != nil {
		t.Fatal("sent again", err)
	}
}

// So does a migration reset that declares the middle path's copy lost.
func TestTailReinjectionSurvivorAfterMigrationReset(t *testing.T) {
	c, peer, _, _, sent := reinjectPair(t, time.Millisecond, 100*time.Millisecond)
	addValidatedPath(t, c, peer, 2, 20*time.Millisecond)
	now := sent.Add(time.Millisecond)
	ids := []uint64{0, 1, 2}
	if b, err := c.nextReinjectedData(2, ids, now); err != nil || b == nil {
		t.Fatal("no reinjection on the middle path", err)
	}
	if b, err := c.nextReinjectedData(0, ids, now); err != nil || b != nil {
		t.Fatal("reinjected data with two copies in flight", err)
	}
	survivor := c.multipath.paths[2].application.resetMigrationRecovery()
	if !survivor {
		t.Fatal("the reset didn't report the surviving copy")
	}
	c.noteReinjectSurvivor(survivor)
	if b, err := c.nextReinjectedData(0, ids, now.Add(time.Millisecond)); err != nil || b == nil {
		t.Fatal("the surviving original wasn't reinjected", err)
	}
}
