package transport

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// closedController is a congestion controller whose window is closed while
// closed is set.
type closedController struct {
	recovery.Controller
	closed *bool
}

func (c closedController) CanSend(flight uint64, size int, inFlight, probe bool) bool {
	return !*c.closed && c.Controller.CanSend(flight, size, inFlight, probe)
}

// Stream writes queue on the faster path. While its window is closed, the
// slower path borrows the queued data, and the stream reassembles.
func TestMultipathStreamDistribution(t *testing.T) {
	for _, version := range []wire.Version{wire.Version1, wire.Version2} {
		c, peer := sendingPathPair(t, version)
		for _, conn := range []*Conn{c, peer} {
			app := conn.multipath.paths[1].application
			app.validation.state = PathValidated
			app.budget.Validate()
		}
		fast := c.multipath.paths[1].application
		setRTT(c.multipath.paths[0].application, 100*time.Millisecond)
		setRTT(fast, 10*time.Millisecond)
		closed := false
		fast.congestion = closedController{fast.congestion, &closed}
		id, err := c.OpenStream(false)
		if err != nil {
			t.Fatal(err)
		}
		var want []byte
		for i := 0; i < 4; i++ {
			data := bytes.Repeat([]byte{byte('a' + i)}, 512)
			n, err := c.WriteStream(id, data, i == 3)
			if err != nil || n != len(data) {
				t.Fatal(n, err)
			}
			want = append(want, data...)
		}
		for path, want := range []int{0, 4} {
			count := 0
			for _, item := range c.multipath.paths[uint64(path)].application.space.queue {
				if _, ok := item.frame.(wire.StreamFrame); ok {
					count++
				}
			}
			if count != want {
				t.Fatalf("path %d has %d stream frames, want %d", path, count, want)
			}
		}
		now := time.Unix(101, 0)
		sent := map[uint64]int{}
		for i := 0; i < 20; i++ {
			closed = i%2 == 0
			path, packet, err := c.nextMultipathPacket(now.Add(time.Duration(i) * time.Millisecond))
			if err != nil {
				t.Fatal(err)
			}
			if packet == nil {
				continue
			}
			sent[path]++
			if err := peer.handleMultipathPacket(packet, now.Add(time.Duration(i)*time.Millisecond)); err != nil {
				t.Fatal(err)
			}
		}
		if sent[0] == 0 || sent[1] == 0 {
			t.Fatal("did not transmit on both paths", sent)
		}
		received, err := peer.AcceptStream(false)
		if err != nil {
			t.Fatal(err)
		}
		data := make([]byte, len(want)+1)
		n, err := peer.ReadStream(received, data)
		if err != io.EOF || !bytes.Equal(data[:n], want) {
			t.Fatalf("reassembly n=%d err=%v", n, err)
		}
	}
}

func TestMultipathEnqueueEligibility(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	p := c.multipath
	// An unvalidated secondary cannot take application data.
	if id, ok := c.applicationEnqueuePath(); !ok || id != 0 {
		t.Fatal(id, ok)
	}
	p.paths[1].application.validation.state = PathValidated
	setRTT(p.paths[0].application, 50*time.Millisecond)
	setRTT(p.paths[1].application, 50*time.Millisecond)
	// Equal RTTs: the first path.
	if id, ok := c.applicationEnqueuePath(); !ok || id != 0 {
		t.Fatal(id, ok)
	}
	// The faster path, once its RTT is lower.
	setRTT(p.paths[1].application, 20*time.Millisecond)
	if id, ok := c.applicationEnqueuePath(); !ok || id != 1 {
		t.Fatal(id, ok)
	}
	// A path without a sample holds only the initial RTT (333 ms), which
	// must not beat a sampled path even when that path is slower.
	setRTT(p.paths[0].application, 400*time.Millisecond)
	p.paths[1].application.sent.RTT = recovery.NewRTT()
	if id, ok := c.applicationEnqueuePath(); !ok || id != 0 {
		t.Fatal("unsampled path chosen over a sampled one", id, ok)
	}
	setRTT(p.paths[0].application, 50*time.Millisecond)
	setRTT(p.paths[1].application, 20*time.Millisecond)
	p.paths[1].backup = true
	if id, ok := c.applicationEnqueuePath(); !ok || id != 0 {
		t.Fatal("backup chosen over available", id, ok)
	}
	if _, err := p.beginAbandon(0); err != nil {
		t.Fatal(err)
	}
	if id, ok := c.applicationEnqueuePath(); !ok || id != 1 {
		t.Fatal("backup unavailable after primary abandonment", id, ok)
	}
}

// setRTT gives app an RTT estimate of d, as many samples would.
func setRTT(app *pathApplication, d time.Duration) {
	app.sent.RTT = recovery.NewRTT()
	for range 20 {
		app.sent.RTT.Update(d, 0, 0, true)
	}
	app.sent.RTT.Variation = d / 2
}

// A new path whose first RTT sample was far too high is used once a second one
// shows it is the faster, and gets one without having data to send.
func TestNewPathOutlivesBadFirstSample(t *testing.T) {
	c, peer := sendingPathPair(t, wire.Version1)
	now := time.Unix(100, 0)
	if err := c.validateMultipathPath(1); err != nil {
		t.Fatal(err)
	}
	app := c.multipath.path(1).application
	app.budget.Validate()
	peer.multipath.path(1).application.budget.Validate()
	for range 10 {
		for _, ends := range [][2]*Conn{{c, peer}, {peer, c}} {
			if app.validation.state == PathValidated {
				break
			}
			if b, err := ends[0].nextPacketOnPath(1, now); err != nil {
				t.Fatal(err)
			} else if b != nil {
				if err := ends[1].handleMultipathPacket(b, now); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if app.validation.state != PathValidated {
		t.Fatal("not validated")
	}
	if q := app.space.queue; len(q) != 1 || q[0].frame != (wire.PingFrame{}) {
		t.Fatal("no PING to take another sample from")
	}
	// It doesn't put off the search for a larger packet size.
	if err := c.startPathMTUSearch(1, 1500); err != nil {
		t.Fatal(err)
	}
	app.space.ackPending = false
	if b, err := c.nextPacketOnPath(1, now); err != nil || len(b) <= minimumQUICMTU {
		t.Fatal("first packet is", len(b), "bytes, not a size probe", err)
	}
	ping, err := c.nextPacketOnPath(1, now)
	if err != nil || ping == nil || len(ping) > 100 {
		t.Fatal("second packet is", len(ping), "bytes, not the PING", err)
	}
	setRTT(c.multipath.path(0).application, 90*time.Millisecond)
	app.sent.RTT = recovery.NewRTT()
	app.sent.RTT.Update(125*time.Millisecond, 25*time.Millisecond, 25*time.Millisecond, true)
	if id, ok := c.applicationEnqueuePath(); !ok || id != 0 {
		t.Fatal("chose", id, ok)
	}
	// The PING's ACK is the second sample, though the peer delays it.
	if err := peer.handleMultipathPacket(ping, now.Add(25*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	ack, err := peer.nextPacketOnPath(1, now.Add(50*time.Millisecond))
	if err != nil || ack == nil {
		t.Fatal("no ACK of the PING", err)
	}
	if err := c.handleMultipathPacket(ack, now.Add(75*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if id, ok := c.applicationEnqueuePath(); !ok || id != 1 {
		t.Fatal("chose", id, ok, "with smoothed", app.sent.RTT.Smoothed)
	}
}
