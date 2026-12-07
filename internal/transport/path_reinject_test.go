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
	setRTT := func(id uint64, d time.Duration) {
		rtt := &c.multipath.paths[id].application.sent.RTT
		rtt.Sampled, rtt.Smoothed = true, d
	}
	setRTT(0, fast)
	setRTT(1, slow)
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
