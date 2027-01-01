package transport

import (
	"slices"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// silencedPair is a sending pair whose path 0, the faster, has a STREAM frame
// and a MAX_DATA in flight and then n PTOs unanswered.
func silencedPair(t *testing.T, n int) (*Conn, uint64, time.Time) {
	t.Helper()
	c, _ := sendingPathPair(t, wire.Version1)
	return silenced(t, c, n)
}

func silenced(t *testing.T, c *Conn, n int) (*Conn, uint64, time.Time) {
	t.Helper()
	for id, state := range c.multipath.all() {
		app := state.application
		app.budget.Validate()
		app.validation.state = PathValidated
		app.space.ackPending = false
		rtt := &app.sent.RTT
		rtt.Smoothed, rtt.Variation, rtt.Sampled = 10*time.Millisecond, 0, true
		if id > 0 {
			rtt.Smoothed = 2 * time.Second // no PTO of its own meanwhile
		}
	}
	stream, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.queueFrameOnPath(0, wire.MaxDataFrame{Maximum: 1 << 40}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WriteStream(stream, []byte("taken by a silent path"), true); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(101, 0)
	for len(c.multipath.path(0).application.space.queue) != 0 {
		if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
			t.Fatal("send", err)
		}
	}
	now = silencePath(t, c, 0, n, now)
	rescueDue(c)
	return c, stream, now
}

// rescueDue does what the next output pass would first.
func rescueDue(c *Conn) {
	if c.multipath.rescueDue {
		c.rescueSilentPaths(time.Unix(101, 0))
	}
}

// sendQueued sends all path id has queued.
func sendQueued(t *testing.T, c *Conn, id uint64, now time.Time) {
	t.Helper()
	for len(c.multipath.path(id).application.space.queue) != 0 {
		if b, err := c.nextPacketOnPath(id, now); err != nil || b == nil {
			t.Fatal("sending on path", id, err)
		}
	}
}

func acknowledgeLast(t *testing.T, c *Conn, id uint64, now time.Time) {
	t.Helper()
	last := c.multipath.path(id).application.space.nextPN - 1
	ack := wire.PathAckFrame{PathID: id, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: last, Largest: last}}}}
	if err := c.dispatchMultipathPacket(&pathPacket{pathID: id, receipt: NewPacket, frames: []wire.Frame{ack}}, now); err != nil {
		t.Fatal(err)
	}
}

// sentRanges acknowledges everything app has in flight, and none of the packet
// numbers skipped in between.
func sentRanges(app *pathApplication) (ranges []wire.AckRange) {
	for pn := range app.space.sent.all() {
		if len(ranges) > 0 && ranges[0].Largest+1 == pn {
			ranges[0].Largest = pn
		} else {
			ranges = slices.Insert(ranges, 0, wire.AckRange{Smallest: pn, Largest: pn})
		}
	}
	return ranges
}

// silencePath has path id's PTO expire n times, sending each probe but the
// last.
func silencePath(t *testing.T, c *Conn, id uint64, n int, now time.Time) time.Time {
	t.Helper()
	app := c.multipath.path(id).application
	for i := range n {
		if i > 0 {
			if b, err := c.nextPacketOnPath(id, now); err != nil || b == nil {
				t.Fatal("no probe", err)
			}
		}
		now = app.timer.Deadline()
		if err := c.expireMultipathRecovery(now); err != nil {
			t.Fatal(err)
		}
	}
	return now
}

// losePathData declares the last STREAM frame path id sent lost.
func losePathData(t *testing.T, c *Conn, id uint64) {
	t.Helper()
	app := c.multipath.path(id).application
	var lost []recovery.Packet
	for pn, item := range app.space.sent.items() {
		if _, ok := item.frame.(wire.StreamFrame); ok {
			lost = []recovery.Packet{{Number: pn}}
		}
	}
	if lost == nil {
		t.Fatal("no STREAM frame in flight on path", id)
	}
	c.notePathLoss(id, app, lost)
}

func queuedKinds(app *pathApplication) (data, control, pings int) {
	for _, item := range app.space.queue {
		switch item.frame.(type) {
		case wire.StreamFrame:
			data++
		case wire.PingFrame:
			pings++
		default:
			control++
		}
	}
	return
}

// Two PTOs unanswered on one path move what it was carrying, data and control
// frames, to the other, once, along with all new output. One PTO doesn't.
func TestSilentPathIsRescued(t *testing.T) {
	c, _, _ := silencedPair(t, 1)
	if data, control, _ := queuedKinds(c.multipath.path(1).application); data+control != 0 {
		t.Fatal("moved after one PTO")
	}
	c, stream, now := silencedPair(t, 2)
	silent, other := c.multipath.path(0).application, c.multipath.path(1).application
	if data, control, _ := queuedKinds(other); data != 1 || control != 1 {
		t.Fatal("queued on the other path:", data, "data,", control, "control")
	}
	if id, ok := c.applicationEnqueuePath(); !ok || id != 1 {
		t.Fatal("new data goes to path", id)
	}
	if id, ok := c.survivingPath(^uint64(0)); !ok || id != 1 {
		t.Fatal("control frames go to path", id)
	}
	sendQueued(t, c, 1, now)
	// Its probes carry nothing else, and nothing is moved twice.
	charged := c.queuedBytes
	for range 3 {
		if _, _, pings := queuedKinds(silent); len(silent.space.queue) != 1 || pings != 1 {
			t.Fatal("the silent path's queue has", len(silent.space.queue), "frames,", pings, "of them PINGs")
		}
		if silent.space.queue[0].bytes != 0 {
			t.Fatal("PING charged to the send buffer")
		}
		if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
			t.Fatal("no probe", err)
		}
		if silent.probePending || c.mayBorrow(0) {
			t.Fatal("the silent path can take data")
		}
		now = silencePath(t, c, 0, 1, now)
		rescueDue(c)
		if c.queuedBytes != charged {
			t.Fatal("probes charged to the send buffer:", c.queuedBytes-charged)
		}
		if len(other.space.queue) != 0 {
			t.Fatal("moved again")
		}
	}
	// An ACK owed for a packet that did come in on it goes back the same way:
	// the other path may be the one that no longer works.
	if _, err := silent.space.received.Record(silent.space.received.Expected(), now); err != nil {
		t.Fatal(err)
	}
	silent.space.ackPending = true
	if id, b, err := c.nextMultipathPacket(now); err != nil || b == nil || id != 0 || silent.space.ackPending {
		t.Fatal("ACK sent on path", id, err)
	}
	// If the other path loses its copy, the silent path's isn't waited for.
	losePathData(t, c, 1)
	if data, _, _ := queuedKinds(other); data != 1 {
		t.Fatal("queued again after a loss:", data)
	}
	// The other path's copy completes the data.
	ack := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: sentRanges(other)}}
	if err := c.dispatchMultipathPacket(&pathPacket{pathID: 1, receipt: NewPacket, frames: []wire.Frame{ack}}, now); err != nil {
		t.Fatal(err)
	}
	if err := c.StreamAcknowledged(stream); err != nil {
		t.Fatal(err)
	}
}

// With both paths silent, neither is avoided. The first to answer carries
// what the other had.
func TestFirstPathToAnswerRescuesTheOther(t *testing.T) {
	c, _, now := silencedPair(t, silentPTOs)
	silent, other := c.multipath.path(0).application, c.multipath.path(1).application
	sendQueued(t, c, 1, now)
	if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
		t.Fatal("probe", err)
	}
	now = silencePath(t, c, 1, silentPTOs, now)
	if c.avoided(silent) || c.avoided(other) {
		t.Fatal("avoiding a path with none better")
	}
	// Path 0 answers its last probe.
	acknowledgeLast(t, c, 0, now)
	rescueDue(c)
	if silent.silent() || !c.avoided(other) {
		t.Fatal("path 0 answered and isn't preferred")
	}
	if data, control, _ := queuedKinds(silent); data != 1 || control != 1 {
		t.Fatal("queued on the path that answered:", data, "data,", control, "control")
	}
}

// Frames about a path itself stay on it, and a lone path isn't avoided.
func TestSilentPathKeepsItsOwnFrames(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	for _, state := range c.multipath.all() {
		state.application.budget.Validate()
		state.application.validation.state = PathValidated
	}
	app := c.multipath.path(0).application
	for _, f := range []wire.Frame{wire.PathResponseFrame{}, wire.PathChallengeFrame{}, wire.PingFrame{}, wire.MaxDataFrame{Maximum: 1 << 40}} {
		if err := c.queueFrameOnPath(0, f); err != nil {
			t.Fatal(err)
		}
	}
	*app.timer = silentTimer(t)
	c.multipath.rescueDue = true
	rescueDue(c)
	if _, control, pings := queuedKinds(app); control != 2 || pings != 1 {
		t.Fatal("left on the path:", control, "of its own frames,", pings, "PINGs")
	}
	if _, control, _ := queuedKinds(c.multipath.path(1).application); control != 1 {
		t.Fatal("MAX_DATA not moved")
	}
	c.multipath.path(1).application.validation.state = PathValidating
	if c.avoided(app) {
		t.Fatal("avoiding the only validated path")
	}
}

// The original's end, by loss or with its path, queues nothing while its
// replacement is queued or in flight. The loss of the replacement does.
func TestRescuedDataHasOneCopy(t *testing.T) {
	for _, abandon := range []bool{false, true} {
		for _, sent := range []bool{false, true} {
			c, _, now := silencedPair(t, silentPTOs)
			other := c.multipath.path(1).application
			if sent {
				sendQueued(t, c, 1, now)
			}
			if abandon {
				network := pathTuple{}
				other.network = &network
				if err := c.abandonRequestedPath(0); err != nil {
					t.Fatal(err)
				}
			} else {
				losePathData(t, c, 0)
			}
			want := 1
			if sent {
				want = 0
			}
			if data, _, _ := queuedKinds(other); data != want {
				t.Fatalf("abandon=%v sent=%v: %d queued, want %d", abandon, sent, data, want)
			}
			sendQueued(t, c, 1, now)
			losePathData(t, c, 1)
			if data, _, _ := queuedKinds(other); data != 1 {
				t.Fatalf("abandon=%v sent=%v: %d queued after losing the only copy", abandon, sent, data)
			}
		}
	}
}

// Data already resent on the other path isn't sent there a third time, and that
// copy's loss is repaired.
func TestRescueLeavesReinjectedCopy(t *testing.T) {
	c, _, now := silencedPair(t, 1)
	sendQueued(t, c, 0, now)
	other := c.multipath.path(1).application
	first := c.multipath.path(0).application
	var item *sendItem
	for _, sent := range first.space.sent.items() {
		if _, ok := sent.frame.(wire.StreamFrame); ok {
			item = sent
		}
	}
	// The PTO's second probe puts it in a second packet.
	if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
		t.Fatal("no second probe", err)
	}
	packets := 0
	for _, sent := range first.space.sent.items() {
		visitSendLeaves(sent, func(part *sendItem) bool {
			if part == item {
				packets++
			}
			return false
		})
	}
	if packets != 2 {
		t.Fatal("setup: packets with the data:", packets)
	}
	// As nextReinjectedData does.
	item.queued = true
	other.space.appendQueue(item)
	sendQueued(t, c, 1, now)
	item.reinjected = true
	silencePath(t, c, 0, 1, now)
	rescueDue(c)
	if data, _, _ := queuedKinds(other); data != 0 {
		t.Fatal("sent there again")
	}
	losePathData(t, c, 1)
	if data, _, _ := queuedKinds(other); data != 1 {
		t.Fatal("not queued after losing the only copy")
	}
}

// addThirdPath gives c a path 2 prepared as sendingPathPair prepares path 1.
func addThirdPath(t *testing.T, c, peer *Conn) {
	t.Helper()
	for _, conn := range []*Conn{c, peer} {
		if _, err := conn.multipath.issue(2); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.multipath.application(2); err != nil {
			t.Fatal(err)
		}
	}
	for seq, id := range peer.multipath.path(2).local.active {
		f := wire.PathNewConnectionIDFrame{PathID: 2, NewConnectionIDFrame: wire.NewConnectionIDFrame{Sequence: seq, ConnectionID: id.cid, StatelessResetToken: id.token}}
		if _, err := c.multipath.receiveNew(f); err != nil {
			t.Fatal(err)
		}
	}
}

// Data rescued onto a path that then goes silent too is rescued again.
func TestRescueSurvivesSecondSilentPath(t *testing.T) {
	c, peer := sendingPathPair(t, wire.Version1)
	addThirdPath(t, c, peer)
	c, _, now := silenced(t, c, silentPTOs)
	third := c.multipath.path(2).application
	third.sent.RTT.Smoothed = time.Hour // last choice, and no PTO of its own
	if data, control, _ := queuedKinds(c.multipath.path(1).application); data != 1 || control != 1 {
		t.Fatal("queued on path 1:", data, "data,", control, "control")
	}
	sendQueued(t, c, 1, now)
	silencePath(t, c, 1, silentPTOs, now)
	rescueDue(c)
	if data, control, _ := queuedKinds(third); data != 1 || control != 1 {
		t.Fatal("queued on path 2:", data, "data,", control, "control")
	}
}

// A path that becomes usable takes over at the next output pass, not at the
// silent path's next PTO.
func TestNewPathRescuesSilentOne(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	second := c.multipath.path(1).application
	validate := func() { second.validation.state = PathValidated }
	c, _, now := silenced(t, c, 0)
	second.validation.state = PathValidating
	now = silencePath(t, c, 0, 4, now)
	rescueDue(c)
	if data, _, _ := queuedKinds(second); data != 0 {
		t.Fatal("moved to a path not validated")
	}
	validate()
	for range 4 {
		if _, _, err := c.nextMultipathPacket(now); err != nil {
			t.Fatal(err)
		}
	}
	found := false
	for _, item := range second.space.sent.items() {
		_, data := item.frame.(wire.StreamFrame)
		found = found || data
	}
	if !found {
		t.Fatal("not sent on the new path")
	}
}

// A silent path left alone carries everything. The next path to open takes
// that over too, without another PTO.
func TestRescueAfterSurvivorAbandoned(t *testing.T) {
	c, peer := sendingPathPair(t, wire.Version1)
	addThirdPath(t, c, peer)
	third := c.multipath.path(2).application
	c, _, now := silenced(t, c, 0)
	third.validation.state = PathValidating
	now = silencePath(t, c, 0, silentPTOs, now)
	rescueDue(c)
	for _, id := range []uint64{0, 1} {
		network := pathTuple{}
		c.multipath.path(id).application.network = &network
	}
	sendQueued(t, c, 1, now)
	if err := c.abandonRequestedPath(1); err != nil {
		t.Fatal(err)
	}
	rescueDue(c)
	sendQueued(t, c, 0, now)
	third.validation.state = PathValidated
	rescueDue(c)
	if data, _, _ := queuedKinds(third); data != 1 {
		t.Fatal("queued on the new path:", data)
	}
}

// Moving a flight leaves its packets to recovery: none becomes reclaimable, or
// is visited by every ACK, until it is declared lost.
func TestRescueKeepsPacketsTracked(t *testing.T) {
	c, stream, now := silencedPair(t, silentPTOs)
	silent := c.multipath.path(0).application
	if len(silent.space.untracked) != 0 {
		t.Fatal("untracked packets:", len(silent.space.untracked))
	}
	sendQueued(t, c, 1, now)
	ack := wire.PathAckFrame{PathID: 0, AckFrame: wire.AckFrame{Ranges: sentRanges(silent)}}
	if err := c.dispatchMultipathPacket(&pathPacket{pathID: 0, receipt: NewPacket, frames: []wire.Frame{ack}}, now); err != nil {
		t.Fatal(err)
	}
	if err := c.StreamAcknowledged(stream); err != nil {
		t.Fatal("late ACK of the original:", err)
	}
	if silent.silent() {
		t.Fatal("still silent")
	}
}

// A DATAGRAM too large for the path new data goes to moves to one it fits.
func TestRescueFindsPathForLargeDatagram(t *testing.T) {
	c, peer := sendingPathPair(t, wire.Version1)
	addThirdPath(t, c, peer)
	c, _, _ = silenced(t, c, silentPTOs)
	small, large := c.multipath.path(1).application, c.multipath.path(2).application
	small.sent.RTT.Smoothed, large.sent.RTT.Smoothed = time.Second, time.Hour
	large.mtu = &mtuSearch{confirmed: 1452}
	item := &sendItem{frame: wire.DatagramFrame{Data: make([]byte, 1300)}, queued: true}
	if c.borrowable(item, 1) || !c.borrowable(item, 2) {
		t.Fatal("setup: fits", c.borrowable(item, 1), c.borrowable(item, 2))
	}
	c.multipath.path(0).application.space.appendQueue(item)
	rescueDue(c)
	if queue := large.space.queue; len(queue) != 1 || queue[0] != item {
		t.Fatal("not moved to the path it fits")
	}
}

// Everything that picks a path for the connection prefers one that answers.
func TestSelectorsAvoidSilentPath(t *testing.T) {
	c, peer := sendingPathPair(t, wire.Version1)
	addThirdPath(t, c, peer)
	c, _, now := silenced(t, c, silentPTOs)
	other := c.multipath.path(1).application
	sendQueued(t, c, 1, now)
	c.multipath.path(0).application.space.releaseQueue()
	if id, _, ok := c.keepAlivePath(25 * time.Millisecond); !ok || id == 0 {
		t.Fatal("keepalive on path", id)
	}
	if err := c.queuePathControl(0, wire.MaxPathIDFrame{Maximum: 3}); err != nil {
		t.Fatal(err)
	}
	if _, control, _ := queuedKinds(other); control != 1 {
		t.Fatal("control frame not on path 1")
	}
	for _, state := range c.multipath.all() {
		network := pathTuple{}
		state.application.network = &network
	}
	if err := c.abandonRequestedPath(2); err != nil {
		t.Fatal(err)
	}
	if _, control, _ := queuedKinds(other); control != 2 {
		t.Fatal("PATH_ABANDON not on path 1")
	}
}

// A path not yet proven to work, or moving to another network, can't take over:
// what goes to it may be lost, or wait.
func TestOnlyWorkingPathTakesOver(t *testing.T) {
	for _, moving := range []bool{false, true} {
		c, _ := sendingPathPair(t, wire.Version1)
		c, _, now := silenced(t, c, 0)
		first, second := c.multipath.path(0).application, c.multipath.path(1).application
		if moving {
			second.localMigrations = []*migrationCandidate{{validation: pathValidation{state: PathValidating}}}
		} else {
			second.validation.state = PathValidating
		}
		silencePath(t, c, 0, 3, now)
		rescueDue(c)
		if data, control, _ := queuedKinds(second); data+control != 0 || c.avoided(first) {
			t.Fatalf("moving=%v: moved to a path that can't carry it", moving)
		}
		if moving {
			continue // it can still take control frames
		}
		if id, ok := c.survivingPath(^uint64(0)); !ok || id != 0 {
			t.Fatal("control frames go to path", id)
		}
		if err := c.queuePathControl(0, wire.MaxPathIDFrame{Maximum: 3}); err != nil {
			t.Fatal(err)
		}
		if _, control, _ := queuedKinds(second); control != 0 {
			t.Fatal("control frame queued on an unproven path")
		}
	}
}

// Probes of a silent path don't put off the connection's keepalive, which the
// path that answers needs.
func TestSilentPathProbesLeaveKeepAlive(t *testing.T) {
	c, _, now := silencedPair(t, silentPTOs)
	c.config.KeepAlivePeriod = time.Second
	sendQueued(t, c, 1, now)
	c.receivedIdleActivity(now)
	due := c.keepAliveDeadline()
	if due.IsZero() {
		t.Fatal("setup: no keepalive due")
	}
	if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
		t.Fatal("no probe", err)
	}
	if got := c.keepAliveDeadline(); got != due {
		t.Fatal("keepalive moved from", due, "to", got)
	}
	// Nor does anything else sent there, such as a packet-size probe.
	if err := c.queueFrameOnPath(0, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
		t.Fatal("no PING", err)
	}
	if got := c.keepAliveDeadline(); got != due {
		t.Fatal("keepalive moved from", due, "to", got)
	}
}

// A keepalive lost on the path that goes silent is followed by one on the path
// that answers, once, and without extending the idle timeout.
func TestLostKeepAliveFollowedOnAnsweringPath(t *testing.T) {
	c, _, now := silencedPair(t, 0)
	c.config.KeepAlivePeriod = time.Second
	first := c.multipath.path(0).application
	ack := wire.PathAckFrame{PathID: 0, AckFrame: wire.AckFrame{Ranges: sentRanges(first)}}
	if err := c.dispatchMultipathPacket(&pathPacket{pathID: 0, receipt: NewPacket, frames: []wire.Frame{ack}}, now); err != nil {
		t.Fatal(err)
	}
	c.receivedIdleActivity(now)
	now = c.keepAliveDeadline()
	if err := c.queueKeepAlive(now); err != nil {
		t.Fatal(err)
	}
	sendQueued(t, c, 0, now)
	if !c.keepAliveDeadline().IsZero() {
		t.Fatal("setup: the keepalive wasn't sent")
	}
	idle := c.IdleDeadline()
	second := c.multipath.path(1).application
	followed := func(want int) {
		t.Helper()
		rescueDue(c)
		rescueDue(c)
		if _, _, pings := queuedKinds(second); pings != want {
			t.Fatalf("PINGs on the answering path: %d, want %d", pings, want)
		}
		if want > 0 {
			sendQueued(t, c, 1, now)
		}
	}
	now = silencePath(t, c, 0, silentPTOs, now)
	followed(1)
	if got := c.IdleDeadline(); got != idle {
		t.Fatal("idle timeout moved from", idle, "to", got)
	}
	// While the other path moves, keepalives go out on the silent one again.
	second.localMigrations = []*migrationCandidate{{validation: pathValidation{state: PathValidating}}}
	rescueDue(c)
	second.localMigrations = nil
	followed(1)
	// A keepalive still queued on the path when it goes silent counts too.
	first.rescued = false
	c.receivedIdleActivity(now)
	followed(1)
	// There is none without keepalives.
	first.rescued = false
	c.config.KeepAlivePeriod = 0
	followed(0)
}

// With no path answering, one held up by a move, or by a new check of its
// packet size, still carries control frames before a silent one.
func TestControlPrefersHeldUpPathToSilentOne(t *testing.T) {
	for _, moving := range []bool{false, true} {
		c, _, _ := silencedPair(t, silentPTOs)
		second := c.multipath.path(1).application
		if moving {
			second.localMigrations = []*migrationCandidate{{validation: pathValidation{state: PathValidating}}}
		} else {
			second.validation.state, second.mtuNeedsValidation = PathValidating, true
		}
		if id, ok := c.survivingPath(^uint64(0)); !ok || id != 1 {
			t.Fatalf("moving=%v: chose path %d", moving, id)
		}
	}
}

// With every path silent, the fastest is still the one used.
func TestAllSilentPrefersFastest(t *testing.T) {
	c, _, now := silencedPair(t, silentPTOs)
	sendQueued(t, c, 1, now)
	sendQueued(t, c, 0, now)
	silencePath(t, c, 1, silentPTOs, now)
	for id, state := range c.multipath.all() {
		setRTT(state.application, time.Duration(2-id)*time.Second)
	}
	if id, ok := c.applicationEnqueuePath(); !ok || id != 1 {
		t.Fatal("chose path", id)
	}
}

func silentTimer(t *testing.T) (timer recovery.Timer) {
	t.Helper()
	sent, err := recovery.NewSent(16)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(101, 0)
	if err := sent.OnSent(recovery.Application, recovery.Packet{SentAt: now, Bytes: 50, AckEliciting: true, InFlight: true}); err != nil {
		t.Fatal(err)
	}
	for range silentPTOs {
		timer.Arm(sent, now, recovery.TimerState{Confirmed: true, PeerValidated: true})
		if _, due := timer.Expire(sent, timer.Deadline()); !due {
			t.Fatal("no PTO")
		}
	}
	return timer
}

// However long a path has been silent beside a working one, its next probe is
// at most 15 seconds away, and its probes don't use up the ledger.
func TestSilentPathProbedThroughLongOutage(t *testing.T) {
	c, _, now := silencedPair(t, silentPTOs)
	app := c.multipath.path(0).application
	if err := c.startPathMTUSearch(0, 1500); err != nil {
		t.Fatal(err)
	}
	tracked := app.space.sent.len()
	start, probes := now, 0
	for now.Sub(start) < 24*time.Hour {
		if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil || len(b) > 100 {
			t.Fatal("after", now.Sub(start), "a probe of", len(b), "bytes", err)
		}
		if b, err := c.nextPacketOnPath(0, now); err != nil || b != nil {
			t.Fatal("after", now.Sub(start), "a second packet of", len(b), "bytes", err)
		}
		probes++
		// The other path keeps answering.
		sendQueued(t, c, 1, now)
		if last := c.multipath.path(1).application; last.space.sent.len() > 0 {
			ack := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: sentRanges(last)}}
			if err := c.dispatchMultipathPacket(&pathPacket{pathID: 1, receipt: NewPacket, frames: []wire.Frame{ack}}, now); err != nil {
				t.Fatal(err)
			}
		}
		if n := app.space.sent.len(); n > tracked+16 || app.sent.Outstanding(recovery.Application) > tracked+16 || probes == keptProbes && n < keptProbes {
			t.Fatal(probes, "probes left", n, "packets tracked, from", tracked)
		}
		next := app.timer.Deadline()
		if next.IsZero() || next.Sub(now) > 15*time.Second {
			t.Fatal("after", now.Sub(start), "the next probe is in", next.Sub(now))
		}
		now = next
		if err := c.expireMultipathRecovery(now); err != nil {
			t.Fatal(err)
		}
		rescueDue(c)
	}
	if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
		t.Fatal("no probe", err)
	}
	acknowledgeLast(t, c, 0, now)
	if app.silent() {
		t.Fatal("still silent after an answer")
	}
}

// Paths silent together back off far. Once one answers, the other's next probe
// is no longer as far off.
func TestAnswerElsewhereHastensProbe(t *testing.T) {
	c, _, now := silencedPair(t, 14)
	other := c.multipath.path(1).application
	if err := c.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	sendQueued(t, c, 1, now)
	now = silencePath(t, c, 1, silentPTOs, now)
	rescueDue(c)
	app := c.multipath.path(0).application
	if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
		t.Fatal("no probe", err)
	}
	if _, err := c.nextPacketOnPath(1, now); err != nil {
		t.Fatal(err)
	}
	if wait := app.timer.Deadline().Sub(now); wait <= 15*time.Second {
		t.Fatal("path 0 is probed in only", wait)
	}
	acknowledgeLast(t, c, 1, now)
	if other.silent() {
		t.Fatal("path 1 still silent")
	}
	c.multipath.rescueDue = true
	c.rescueSilentPaths(now)
	if wait := app.timer.Deadline().Sub(now); wait > 15*time.Second {
		t.Fatal("path 0 is still not probed for", wait)
	}
}

// A timer armed while no path answered for a moment, between output passes, is
// armed again at the next one.
func TestMomentWithoutAnswerLeavesProbesSoon(t *testing.T) {
	c, peer := sendingPathPair(t, wire.Version1)
	addThirdPath(t, c, peer)
	c, _, now := silenced(t, c, 14)
	c.multipath.path(1).application.sent.RTT.Smoothed = time.Hour
	if err := c.queueFrameOnPath(2, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	sendQueued(t, c, 2, now)
	app, second, third := c.multipath.path(0).application, c.multipath.path(1).application, c.multipath.path(2).application
	now = silencePath(t, c, 2, silentPTOs, now)
	if _, err := c.nextPacketOnPath(2, now); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		rescueDue(c)
		if _, err := c.nextPacketOnPath(0, now); err != nil {
			t.Fatal(err)
		}
	}
	if !third.silent() || !app.armedBeside {
		t.Fatal("set up: third path silent", third.silent(), "first armed beside", app.armedBeside)
	}
	second.validation.state = PathValidating
	c.armPathRecovery(0, now)
	if wait := app.timer.Deadline().Sub(now); wait <= 15*time.Second {
		t.Fatal("with no path answering, probed in only", wait)
	}
	second.validation.state = PathValidated
	rescueDue(c)
	if wait := app.timer.Deadline().Sub(now); wait > 15*time.Second {
		t.Fatal("not probed for", wait)
	}
}

// Whatever a silent path's probes carry, whenever they went, and whatever of
// the room for them is taken when it falls silent, there is room for the next.
func TestSilentPathProbesFitFullLedger(t *testing.T) {
	for _, tc := range []struct {
		name             string
		responses, blink bool
		taken            int
	}{{name: "PINGs"}, {name: "responses", responses: true}, {name: "other path blinks", blink: true}, {name: "room taken", taken: probeHeadroom * 3 / 4}} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, now := silencedPair(t, silentPTOs)
			app, other := c.multipath.path(0).application, c.multipath.path(1).application
			for n := app.sent.Outstanding(recovery.Application); n < maxSentPackets+tc.taken; n++ {
				pn := app.space.nextPN
				if err := app.sent.OnSent(recovery.Application, recovery.Packet{Number: pn, SentAt: now, Bytes: 50, AckEliciting: true, InFlight: true}); err != nil {
					t.Fatal(err)
				}
				// Something never dropped, or a PING.
				var frame wire.Frame = wire.PathChallengeFrame{}
				if n%4096 == 0 || n >= maxSentPackets {
					frame = wire.PingFrame{}
				}
				app.space.sent.set(pn, &sendItem{frame: frame})
				app.space.nextPN++
			}
			for n := range 5 * probeHeadroom {
				if tc.responses {
					if err := c.queueFrameOnPath(0, wire.PathResponseFrame{Data: [8]byte{byte(n)}}); err != nil {
						t.Fatal(err)
					}
				}
				if tc.blink {
					other.validation.state = PathValidating
				}
				if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
					t.Fatal("probe", n, "didn't go:", err)
				}
				other.validation.state = PathValidated
				c.multipath.rescueDue = true
				c.rescueSilentPaths(now)
				now = app.timer.Deadline()
				if err := c.expireMultipathRecovery(now); err != nil {
					t.Fatal(err)
				}
				rescueDue(c)
			}
		})
	}
}

// A probe that found no room while no path answered goes once another does.
func TestWaitingProbeGoesWhenAnotherPathAnswers(t *testing.T) {
	c, _, now := silencedPair(t, silentPTOs)
	app, other := c.multipath.path(0).application, c.multipath.path(1).application
	other.validation.state = PathValidating
	for app.sent.Outstanding(recovery.Application) < maxSentPackets+probeHeadroom {
		pn := app.space.nextPN
		if err := app.sent.OnSent(recovery.Application, recovery.Packet{Number: pn, SentAt: now, Bytes: 50, AckEliciting: true, InFlight: true}); err != nil {
			t.Fatal(err)
		}
		app.space.sent.set(pn, &sendItem{frame: wire.PingFrame{}})
		app.space.nextPN++
	}
	now = now.Add(time.Minute)
	c.multipath.rescueDue = true
	for {
		id, b, err := c.nextMultipathPacket(now)
		if err != nil || b != nil && id == 0 {
			t.Fatal("set up: path 0 sent", len(b), err)
		}
		if b == nil {
			break
		}
	}
	if !app.probePending {
		t.Fatal("set up: no probe waiting")
	}
	other.validation.state = PathValidated
	for range 10 {
		id, b, err := c.nextMultipathPacket(now)
		if err != nil {
			t.Fatal(err)
		}
		if id == 0 && b != nil {
			if wait := app.timer.Deadline().Sub(now); app.probePending || wait <= 0 || wait > 15*time.Second {
				t.Fatal("next probe in", wait, "waiting", app.probePending)
			}
			return
		}
	}
	t.Fatal("the probe is still waiting")
}

// What a silent path was carrying takes no room after a long outage, but isn't
// dropped before another path has it.
func TestLongSilentPathReleasesLedger(t *testing.T) {
	c, _, now := silencedPair(t, 0)
	app, other := c.multipath.path(0).application, c.multipath.path(1).application
	other.validation.state = PathValidating
	// One declared lost before the outage, tracked for a late ACK alone.
	if err := c.queueFrameOnPath(0, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	sendQueued(t, c, 0, now)
	lost := app.space.nextPN - 1
	app.sent.Forget(recovery.Application, lost)
	app.space.untracked = map[uint64]struct{}{lost: {}}
	carried := app.space.sent.len()
	now = silencePath(t, c, 0, 12, now)
	first := app.space.nextPN
	probe := func() {
		t.Helper()
		if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
			t.Fatal("no probe", err)
		}
		now = app.timer.Deadline()
		if err := c.expireMultipathRecovery(now); err != nil {
			t.Fatal(err)
		}
	}
	for range keptProbes {
		probe()
	}
	if carried == 0 || app.space.sent.len() < carried {
		t.Fatal("dropped with no path answering")
	}
	other.validation.state = PathValidated
	probe()
	rescueDue(c)
	if data, control, _ := queuedKinds(other); data != 1 || control != 1 {
		t.Fatal("moved:", data, "data,", control, "control")
	}
	for range keptProbes + 2 {
		probe()
		rescueDue(c)
	}
	for pn, item := range app.space.sent.all() {
		if pn < first {
			t.Fatalf("packet %d still tracked: %T", pn, item.frame)
		}
	}
	if n := app.sent.Outstanding(recovery.Application); n > keptProbes+1 {
		t.Fatal(n, "in flight")
	}
}

// A late ACK of anything a path sent just before it fell silent brings it back,
// however much that was.
func TestRecentPacketsStayTracked(t *testing.T) {
	c, _, now := silencedPair(t, 0)
	app := c.multipath.path(0).application
	for range 3 * keptProbes {
		if err := c.queueFrameOnPath(0, wire.PingFrame{}); err != nil {
			t.Fatal(err)
		}
	}
	first := app.space.nextPN
	sendQueued(t, c, 0, now)
	for start := now; now.Sub(start) < 2*time.Second; {
		now = silencePath(t, c, 0, 2, now)
		rescueDue(c)
		if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
			t.Fatal("no probe", err)
		}
	}
	for app.space.sent.get(first) == nil {
		if first++; first >= app.space.nextPN {
			t.Fatal("nothing tracked")
		}
	}
	if app.space.sent.len() < 3*keptProbes || !app.silent() {
		t.Fatal(app.space.sent.len(), "tracked, silent", app.silent())
	}
	ack := wire.PathAckFrame{PathID: 0, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: first, Largest: first}}}}
	if err := c.dispatchMultipathPacket(&pathPacket{pathID: 0, receipt: NewPacket, frames: []wire.Frame{ack}}, now); err != nil {
		t.Fatal(err)
	}
	if app.silent() {
		t.Fatal("still silent")
	}
}

// A PING charged to the send buffer has its charge returned once every packet
// it went in is dropped.
func TestDroppedProbeReturnsCharge(t *testing.T) {
	c, _, now := silencedPair(t, silentPTOs)
	app := c.multipath.path(0).application
	for _, item := range app.space.queue {
		item.acked = true // the probe already waiting
	}
	before := c.queuedBytes
	if err := c.queueFrameOnPath(0, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	for range 2 * keptProbes {
		if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
			t.Fatal("no probe", err)
		}
		now = app.timer.Deadline()
		if err := c.expireMultipathRecovery(now); err != nil {
			t.Fatal(err)
		}
		rescueDue(c)
	}
	if c.queuedBytes != before {
		t.Fatal("still charged", c.queuedBytes-before, "bytes")
	}
	if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
		t.Fatal("no probe", err)
	}
	acknowledgeLast(t, c, 0, now)
	if c.queuedBytes != before {
		t.Fatal("charge returned twice:", c.queuedBytes-before)
	}
}

// A test of a suspected MTU black hole that an outage left unsettled goes on
// once the path answers.
func TestOutageLeavesBlackholeTestOpen(t *testing.T) {
	c, _, now := silencedPair(t, 0)
	app := c.multipath.path(0).application
	if err := c.startPathMTUSearch(0, 1500); err != nil {
		t.Fatal(err)
	}
	app.mtu.confirmed = 1400
	app.mtuBlackhole.confirming = true
	if b, err := c.nextPacketOnPath(0, now); err != nil || len(b) != 1400 || !app.mtuBlackhole.probing {
		t.Fatal("confirmation of", len(b), "bytes", err)
	}
	now = silencePath(t, c, 0, 12, now)
	for range keptProbes + 4 {
		rescueDue(c)
		if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
			t.Fatal("no probe", err)
		}
		now = app.timer.Deadline()
		if err := c.expireMultipathRecovery(now); err != nil {
			t.Fatal(err)
		}
	}
	if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
		t.Fatal("no probe", err)
	}
	acknowledgeLast(t, c, 0, now)
	for range 5 {
		b, err := c.nextPacketOnPath(0, now)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) == 1400 {
			return
		}
	}
	t.Fatalf("no confirmation: %+v", app.mtuBlackhole)
}

// A client that only receives checks a path once it has gone quiet while
// another brings data, with one PING until the path brings data again.
func TestQuietPathChecked(t *testing.T) {
	for _, test := range []struct {
		name          string
		server, spare bool // the receiver is the server; path 1 never brings data
		want          int
	}{{name: "client", want: 1}, {name: "server", server: true}, {name: "spare", spare: true}} {
		c, peer := sendingPathPair(t, wire.Version1)
		if test.server {
			c, peer = peer, c
		}
		for _, end := range []*Conn{c, peer} {
			for id := range uint64(2) {
				app := end.multipath.path(id).application
				app.budget.Validate()
				app.validation.state = PathValidated
				setRTT(app, 50*time.Millisecond)
			}
		}
		id, err := peer.OpenStream(true)
		if err != nil {
			t.Fatal(err)
		}
		now, offset := time.Unix(100, 0), uint64(0)
		data := func(path uint64, after time.Duration) {
			t.Helper()
			now = now.Add(after)
			if err := peer.queueFrameOnPath(path, wire.StreamFrame{StreamID: uint64(id), Offset: offset, Data: make([]byte, 100)}); err != nil {
				t.Fatal(err)
			}
			offset += 100
			packet, err := peer.nextPacketOnPath(path, now)
			if err != nil || packet == nil {
				t.Fatal("no packet", err)
			}
			if err := c.handleMultipathPacket(packet, now); err != nil {
				t.Fatal(err)
			}
		}
		pings := func(path uint64) (n int) {
			for _, item := range c.multipath.path(path).application.space.queue {
				if item.frame == (wire.PingFrame{}) {
					n++
				}
			}
			return n
		}
		if !test.spare {
			data(1, 0)
		}
		data(0, 0)
		data(0, 100*time.Millisecond)
		if n := pings(1); n != 0 {
			t.Fatal(test.name, "checked too soon", n)
		}
		data(0, time.Second)
		data(0, time.Second)
		if n := pings(1); n != test.want {
			t.Fatal(test.name, n, "PINGs, want", test.want)
		}
		if test.want == 0 {
			continue
		}
		data(1, time.Second) // it is back
		data(0, time.Second)
		if n := pings(1); n != 2 {
			t.Fatal("not checked again", n)
		}
		if n := pings(0); n != 1 {
			t.Fatal(n, "PINGs for the first path's own silence, want 1")
		}
	}
}

// A path that is silent already has its PTO's PINGs, and an abandoned one
// needs none.
func TestQuietPathLeftAlone(t *testing.T) {
	silent, _, now := silencedPair(t, silentPTOs)
	abandoned, _ := sendingPathPair(t, wire.Version1)
	if _, err := abandoned.multipath.beginAbandon(0); err != nil {
		t.Fatal(err)
	}
	for i, c := range []*Conn{silent, abandoned} {
		app := c.multipath.path(0).application
		if app.silent() != (c == silent) {
			t.Fatal("silent", app.silent())
		}
		queued := len(app.space.queue)
		app.dataAt = now
		if err := c.notePathData(1, now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		if n := len(app.space.queue) - queued; n != 0 {
			t.Fatal([]string{"silent", "abandoned"}[i], n, "more PINGs")
		}
	}
}

// Data coming in on a silent path has it probed at once, once a PTO, even with
// its window full, and the ACK brings it back.
func TestDataOnSilentPathProbed(t *testing.T) {
	c, _, now := silencedPair(t, silentPTOs)
	app := c.multipath.path(0).application
	for b := []byte{1}; b != nil; { // the PTO's own
		var err error
		if b, err = c.nextPacketOnPath(0, now); err != nil {
			t.Fatal(err)
		}
	}
	app.sent.BytesInFlight = app.congestion.Window()
	now = now.Add(time.Second)
	probed := func(want bool) {
		t.Helper()
		if err := c.notePathData(0, now); err != nil {
			t.Fatal(err)
		}
		before := app.space.nextPN
		if b, err := c.nextPacketOnPath(0, now); err != nil || (b != nil) != want || want && app.space.nextPN == before {
			t.Fatal("sent", len(b), "bytes", err)
		}
	}
	probed(true)
	probed(false)
	now = now.Add(c.basePTO(app))
	app.mtuNeedsValidation = true // its challenges are paced elsewhere
	if err := c.notePathData(0, now); err != nil || app.probePending || app.mtuChallenge != nil {
		t.Fatal("probed while validating again", err)
	}
	app.mtuNeedsValidation = false
	probed(true)
	acknowledgeLast(t, c, 0, now)
	if app.silent() {
		t.Fatal("still silent")
	}
	now = now.Add(time.Second)
	probed(false)
}
