package transport

import (
	"slices"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// extraProbeCase is an end with three frames in flight, a packet each, a full
// congestion window and nothing queued.
type extraProbeCase struct {
	c      *Conn
	space  *numberSpace
	timer  *recovery.Timer
	expire func(time.Time) error
	next   func(time.Time) ([]byte, error)
	ack    func(pn uint64, now time.Time) error
	now    time.Time
	first  uint64 // the first frame's packet number
}

var extraProbeFrames = []uint64{wire.MaxDataFrame{}.Type(), wire.MaxStreamsFrame{}.Type(), wire.HandshakeDoneFrame{}.Type()}

func newExtraProbeCase(t *testing.T, path bool) *extraProbeCase {
	t.Helper()
	e := &extraProbeCase{}
	var queue func(wire.Frame) error
	var sent *recovery.Sent
	if path {
		c, _ := sendingPathPair(t, wire.Version1)
		useNewReno(t, c)
		app := c.multipath.paths[1].application
		app.budget.Validate()
		app.space.ackPending = false
		c.multipath.paths[0].application.mtuNeedsValidation = true // no other path to carry the data
		e.c, e.space, e.timer, e.now, sent = c, app.space, app.timer, time.Unix(101, 0), app.sent
		e.expire = c.expireMultipathRecovery
		e.next = func(now time.Time) ([]byte, error) { return c.nextPacketOnPath(1, now) }
		e.ack = func(pn uint64, now time.Time) error {
			f := wire.PathAckFrame{PathID: 1, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}}
			return c.dispatchMultipathPacket(&pathPacket{pathID: 1, receipt: NewPacket, frames: []wire.Frame{f}}, now)
		}
		queue = func(f wire.Frame) error { return c.queueFrameOnPath(1, f) }
	} else {
		_, c, now, _ := settledPair(t)
		drain(t, c, now)
		c.spaces[applicationSpace].sent, c.multipath = sentItems{}, nil
		c.recovery.Discard(recovery.Application)
		c.timer = recovery.Timer{}
		e.c, e.space, e.timer, e.now, sent = c, &c.spaces[applicationSpace], &c.timer, now, c.recovery
		e.expire = c.HandleTimeout
		e.next = c.NextDatagram
		e.ack = func(pn uint64, now time.Time) error {
			return c.handleAck(applicationSpace, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}, now)
		}
		queue = func(f wire.Frame) error { return c.enqueue(applicationSpace, f, 1) }
	}
	e.first = ^uint64(0)
	for _, f := range []wire.Frame{wire.MaxDataFrame{Maximum: 1 << 40}, wire.MaxStreamsFrame{Maximum: 1 << 20}, wire.HandshakeDoneFrame{}} {
		if err := queue(f); err != nil {
			t.Fatal(err)
		}
		if got := e.send(t); len(got) != 1 || got[0] != f.Type() {
			t.Fatalf("set up: sent %x, want %x", got, f.Type())
		}
		e.first = min(e.first, e.space.nextPN-1)
	}
	sent.BytesInFlight = 1 << 30
	return e
}

// send sends all it may, and returns the type of frame each packet carries.
func (e *extraProbeCase) send(t *testing.T) (types []uint64) {
	t.Helper()
	for {
		b, err := e.next(e.now)
		if err != nil {
			t.Fatal(err)
		}
		if b == nil {
			return types
		}
		types = append(types, e.space.sent.get(e.space.nextPN-1).frame.Type())
	}
}

func (e *extraProbeCase) pto(t *testing.T) {
	t.Helper()
	if e.timer.Deadline().IsZero() {
		t.Fatal("no PTO armed")
	}
	e.now = e.timer.Deadline()
	backoff := e.timer.Backoff()
	if err := e.expire(e.now); err != nil {
		t.Fatal(err)
	}
	if e.timer.Backoff() != backoff+1 {
		t.Fatal("not a PTO")
	}
}

func eachExtraProbeCase(t *testing.T, test func(*testing.T, *extraProbeCase)) {
	for name, path := range map[string]bool{"base": false, "path": true} {
		t.Run(name, func(t *testing.T) { test(t, newExtraProbeCase(t, path)) })
	}
}

// Each PTO sends two probes past a full window, taking up the data in flight in
// turn. Once nothing has answered for cutOffPTOs, each sends one.
func TestPTOProbesTakeTurns(t *testing.T) {
	eachExtraProbeCase(t, func(t *testing.T, e *extraProbeCase) {
		a, b, c := extraProbeFrames[0], extraProbeFrames[1], extraProbeFrames[2]
		// The probes are in flight too, so the turn passes on to them.
		for i, want := range [][]uint64{{a, b}, {c, a}, {b, c}, {a}, {b}} {
			e.pto(t)
			if got := e.send(t); !slices.Equal(got, want) {
				t.Fatalf("PTO %d sent %x, want %x", i+1, got, want)
			}
		}
	})
}

// An ACK between a PTO's probes shows the path is answering: the second doesn't
// go, nor leaves a later packet free of the window.
func TestACKCancelsExtraProbe(t *testing.T) {
	eachExtraProbeCase(t, func(t *testing.T, e *extraProbeCase) {
		e.pto(t)
		if b, err := e.next(e.now); err != nil || b == nil {
			t.Fatal("no first probe", err)
		}
		if !e.space.extraProbe {
			t.Fatal("set up: no second probe due")
		}
		if err := e.ack(e.first+2, e.now); err != nil {
			t.Fatal(err)
		}
		if e.space.extraProbe {
			t.Fatal("a second probe is still due")
		}
	})
}

// The PTO after a second probe that couldn't go is on time.
func TestTimerIgnoresExtraProbe(t *testing.T) {
	eachExtraProbeCase(t, func(t *testing.T, e *extraProbeCase) {
		e.pto(t)
		last := e.now
		if b, err := e.next(e.now); err != nil || b == nil {
			t.Fatal("no first probe", err)
		}
		if !e.space.extraProbe || !e.timer.Deadline().After(last) {
			t.Fatal("not armed with the second probe due")
		}
	})
}

// With nothing after the last probe's packet to resend, the turn starts over.
func TestProbeTurnStartsOver(t *testing.T) {
	var s numberSpace
	item := &sendItem{frame: wire.PingFrame{}}
	s.sent.set(3, item)
	s.probeFrom = 5
	if got := s.nextToProbe(func(*sendItem) bool { return true }); got != item || s.probeFrom != 4 {
		t.Fatal("got", got, "next from", s.probeFrom)
	}
}

// While a path checks its packet size again its probes are challenges, which are
// few: one a PTO.
func TestNoExtraProbeWhileRevalidating(t *testing.T) {
	e := newExtraProbeCase(t, true)
	e.c.multipath.paths[1].application.mtuNeedsValidation = true
	e.pto(t)
	if e.space.extraProbe {
		t.Fatal("a second probe is due")
	}
}

// Until its second probe goes, a path sends its own data only, and urgently.
func TestExtraProbeGoesFirst(t *testing.T) {
	e := newExtraProbeCase(t, true)
	c := e.c
	app := c.multipath.paths[1].application
	app.validation.state = PathValidated
	search, err := newMTUSearch(1452)
	if err != nil {
		t.Fatal(err)
	}
	app.mtu, app.mtuNextProbe = &search, e.now
	if !c.mayBorrow(1) || !c.mayLend(1, 0) || c.urgentOutputFirst(app) {
		t.Fatal("set up")
	}
	e.space.extraProbe = true
	if c.mayBorrow(1) || c.mayLend(1, 0) || !c.urgentOutputFirst(app) {
		t.Fatal("not first")
	}
	if b, err := e.next(e.now); err != nil || b == nil || len(b) > 100 || e.space.extraProbe {
		t.Fatal("sent", len(b), "bytes", err)
	}
}

// What a path had in flight leaves with its second probe's permission.
func TestExtraProbeForgotten(t *testing.T) {
	for name, forget := range map[string]func(*testing.T, *Conn){
		"moved": func(_ *testing.T, c *Conn) { c.multipath.paths[1].application.resetMigrationRecovery() },
		"evacuated": func(t *testing.T, c *Conn) {
			c.multipath.paths[0].application.mtuNeedsValidation = false
			if err := c.evacuatePath(1); err != nil {
				t.Fatal(err)
			}
		},
		"released": func(_ *testing.T, c *Conn) { c.multipath.paths[1].application.space.releaseQueue() },
	} {
		t.Run(name, func(t *testing.T) {
			e := newExtraProbeCase(t, true)
			e.space.extraProbe = true
			forget(t, e.c)
			if e.space.extraProbe {
				t.Fatal("still due")
			}
		})
	}
}
