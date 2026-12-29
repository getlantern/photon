package transport

import (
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
	for id, state := range c.multipath.all() {
		app := state.application
		app.budget.Validate()
		app.validation.state = PathValidated
		app.space.ackPending = false
		rtt := &app.sent.RTT
		rtt.Smoothed, rtt.Variation, rtt.Sampled = 10*time.Millisecond, 0, true
		if id == 1 {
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
	return c, stream, silencePath(t, c, 0, n, now)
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
	for pn, item := range app.space.sent.all() {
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
	for len(other.space.queue) != 0 {
		if b, err := c.nextPacketOnPath(1, now); err != nil || b == nil {
			t.Fatal("resend", err)
		}
	}
	// Its probes carry nothing else, one each, and nothing is moved twice.
	for range 3 {
		if _, _, pings := queuedKinds(silent); len(silent.space.queue) != 1 || pings != 1 {
			t.Fatal("the silent path's queue has", len(silent.space.queue), "frames,", pings, "of them PINGs")
		}
		if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
			t.Fatal("no probe", err)
		}
		if silent.probePending || c.mayBorrow(0) {
			t.Fatal("the silent path can take data")
		}
		now = silencePath(t, c, 0, 1, now)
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
	first, _ := other.space.sent.first()
	ack := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: first, Largest: other.space.nextPN - 1}}}}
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
	for len(other.space.queue) != 0 {
		if b, err := c.nextPacketOnPath(1, now); err != nil || b == nil {
			t.Fatal("resend", err)
		}
	}
	if b, err := c.nextPacketOnPath(0, now); err != nil || b == nil {
		t.Fatal("probe", err)
	}
	now = silencePath(t, c, 1, silentPTOs, now)
	if c.avoided(silent) || c.avoided(other) {
		t.Fatal("avoiding a path with none better")
	}
	// Path 0 answers its last probe. What it had in flight before is lost, so
	// path 1's copies are the only ones left.
	last := silent.space.nextPN - 1
	ack := wire.PathAckFrame{PathID: 0, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: last, Largest: last}}}}
	if err := c.dispatchMultipathPacket(&pathPacket{pathID: 0, receipt: NewPacket, frames: []wire.Frame{ack}}, now); err != nil {
		t.Fatal(err)
	}
	if silent.silent() || !c.avoided(other) {
		t.Fatal("path 0 answered and isn't preferred")
	}
	if _, control, _ := queuedKinds(silent); control != 1 {
		t.Fatal("queued on the path that answered:", control, "control")
	}
	// Its own copy of the data may still arrive. Once that is lost, the one on
	// the silent path isn't waited for.
	losePathData(t, c, 0)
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
	c.rescueSilentPath(0)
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
