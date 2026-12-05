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
		c.multipath.paths[0].application.sent.RTT.Smoothed = 100 * time.Millisecond
		c.multipath.paths[0].application.sent.RTT.Sampled = true
		fast.sent.RTT.Smoothed = 10 * time.Millisecond
		fast.sent.RTT.Sampled = true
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
	p.paths[0].application.sent.RTT.Smoothed = 50 * time.Millisecond
	p.paths[1].application.sent.RTT.Smoothed = 50 * time.Millisecond
	p.paths[0].application.sent.RTT.Sampled, p.paths[1].application.sent.RTT.Sampled = true, true
	// Equal RTTs: the first path.
	if id, ok := c.applicationEnqueuePath(); !ok || id != 0 {
		t.Fatal(id, ok)
	}
	// The faster path, once its RTT is lower.
	p.paths[1].application.sent.RTT.Smoothed = 20 * time.Millisecond
	if id, ok := c.applicationEnqueuePath(); !ok || id != 1 {
		t.Fatal(id, ok)
	}
	// A path without a sample holds only the initial RTT (333 ms), which
	// must not beat a sampled path even when that path is slower.
	p.paths[0].application.sent.RTT.Smoothed = 400 * time.Millisecond
	p.paths[1].application.sent.RTT = recovery.NewRTT()
	if id, ok := c.applicationEnqueuePath(); !ok || id != 0 {
		t.Fatal("unsampled path chosen over a sampled one", id, ok)
	}
	p.paths[0].application.sent.RTT.Smoothed = 50 * time.Millisecond
	p.paths[1].application.sent.RTT.Smoothed, p.paths[1].application.sent.RTT.Sampled = 20*time.Millisecond, true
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
