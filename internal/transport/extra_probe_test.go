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
	third  uint64 // the third frame's packet number
	sent   *recovery.Sent
}

var extraProbeFrames = []uint64{wire.MaxDataFrame{}.Type(), wire.MaxStreamsFrame{}.Type(), wire.HandshakeDoneFrame{}.Type()}

func newExtraProbeCase(t *testing.T, path bool) *extraProbeCase {
	t.Helper()
	e := &extraProbeCase{}
	var queue func(wire.Frame) error
	var sent *recovery.Sent
	if path {
		c, _ := sendingPathPair(t, wire.Version1) // path 1 isn't validated, so path 0 has none beside it
		useNewReno(t, c)
		app := c.multipath.paths[0].application
		app.budget.Validate()
		app.space.ackPending = false
		e.c, e.space, e.timer, e.now, sent = c, app.space, app.timer, time.Unix(101, 0), app.sent
		e.expire = c.expireMultipathRecovery
		e.next = func(now time.Time) ([]byte, error) { return c.nextPacketOnPath(0, now) }
		e.ack = func(pn uint64, now time.Time) error {
			f := wire.PathAckFrame{PathID: 0, AckFrame: wire.AckFrame{Ranges: []wire.AckRange{{Smallest: pn, Largest: pn}}}}
			return c.dispatchMultipathPacket(&pathPacket{pathID: 0, receipt: NewPacket, frames: []wire.Frame{f}}, now)
		}
		queue = func(f wire.Frame) error { return c.queueFrameOnPath(0, f) }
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
	for _, f := range []wire.Frame{wire.MaxDataFrame{Maximum: 1 << 40}, wire.MaxStreamsFrame{Maximum: 1 << 20}, wire.HandshakeDoneFrame{}} {
		if err := queue(f); err != nil {
			t.Fatal(err)
		}
		if got := e.send(t); len(got) != 1 || got[0] != f.Type() {
			t.Fatalf("set up: sent %x, want %x", got, f.Type())
		}
		e.third = e.space.nextPN - 1
	}
	sent.BytesInFlight = 1 << 30
	e.sent = sent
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
		if err := e.ack(e.third, e.now); err != nil {
			t.Fatal(err)
		}
		e.sent.BytesInFlight = 0
		if got := e.send(t); len(got) != 0 || e.space.extraProbe {
			t.Fatalf("sent %x after the ACK", got)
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

// Data that couldn't go is next once it can, however many probes went meanwhile.
func TestProbeTurnKeepsRefusedData(t *testing.T) {
	var s numberSpace
	refused, other := &sendItem{frame: wire.HandshakeDoneFrame{}}, &sendItem{frame: wire.MaxDataFrame{}}
	s.sent.set(1, refused)
	s.sent.set(2, other)
	for pn := range uint64(5) {
		if probed(&s, func(item *sendItem) bool { return item != refused }) != other {
			t.Fatal("not the data that can go")
		}
		s.sent.set(3+pn, other)
	}
	if probed(&s, func(*sendItem) bool { return true }) != refused {
		t.Fatal("the data that waited isn't next")
	}
}

// Only what may be chosen is checked, not all that is in flight: a check encodes
// the frame.
func TestProbeChecksFewItems(t *testing.T) {
	var s numberSpace
	for pn := range uint64(5000) {
		s.sent.set(pn, &sendItem{frame: wire.MaxDataFrame{Maximum: pn}})
	}
	checked := 0
	got := probed(&s, func(*sendItem) bool { checked++; return true })
	if checked != 1 || got.frame.(wire.MaxDataFrame).Maximum != 0 {
		t.Fatal("checked", checked, "items for", got.frame)
	}
}

// A PING in flight takes no turn from data.
func TestProbePrefersDataToPING(t *testing.T) {
	var s numberSpace
	ping, data := &sendItem{frame: wire.PingFrame{}}, &sendItem{frame: wire.MaxDataFrame{}}
	s.sent.set(1, ping)
	s.sent.set(2, data)
	if probed(&s, func(*sendItem) bool { return true }) != data {
		t.Fatal("probed with the PING")
	}
	if probed(&s, func(item *sendItem) bool { return item == ping }) != ping {
		t.Fatal("not the PING, with no data that can go")
	}
	data.queued = true // on another path, say
	if probed(&s, func(*sendItem) bool { return true }) != ping {
		t.Fatal("probed with data already waiting to go")
	}
}

// While a path checks its packet size again its probes are challenges, which are
// few: one a PTO.
func TestNoExtraProbeWhileRevalidating(t *testing.T) {
	eachExtraProbeCase(t, func(t *testing.T, e *extraProbeCase) {
		probing := func() bool { return e.c.probing(applicationSpace) }
		check := &e.c.baseMTUNeedsValidation
		if e.c.multipath != nil {
			app := e.c.multipath.paths[0].application
			probing, check = app.probing, &app.mtuNeedsValidation
		}
		e.pto(t)
		if b, err := e.next(e.now); err != nil || b == nil || !probing() {
			t.Fatal("set up: no second probe due", err)
		}
		*check = true
		if probing() {
			t.Fatal("a second probe may go")
		}
	})
}

// Through an outage the timer stops doubling, and still each PTO sends one.
func TestHeldPTOSendsOneProbe(t *testing.T) {
	eachExtraProbeCase(t, func(t *testing.T, e *extraProbeCase) {
		// A PTO of about 500 ms is held as soon as cutOffPTOs have gone unanswered.
		e.sent.RTT.Smoothed, e.sent.RTT.Variation, e.sent.RTT.Sampled = 475*time.Millisecond, 0, true
		if err := e.expire(e.now); err != nil { // arms the path's timer anew
			t.Fatal(err)
		}
		for i := range 12 {
			e.now = e.timer.Deadline()
			if err := e.expire(e.now); err != nil {
				t.Fatal(err)
			}
			want := 1
			if i < cutOffPTOs {
				want = 2
			}
			if got := e.send(t); len(got) != want {
				t.Fatalf("PTO %d sent %d probes, want %d", i+1, len(got), want)
			}
		}
		if e.timer.Backoff() != cutOffPTOs {
			t.Fatal("set up: held at", e.timer.Backoff())
		}
	})
}

// Data sent again after a loss has its turn by the newer packet.
func TestProbeTurnSkipsLostPackets(t *testing.T) {
	var s numberSpace
	again, other := &sendItem{frame: wire.HandshakeDoneFrame{}}, &sendItem{frame: wire.MaxDataFrame{}}
	s.sent.set(1, again) // lost
	s.sent.set(2, other)
	s.sent.set(3, again)
	if probed(&s, func(*sendItem) bool { return true }) != other {
		t.Fatal("the resent item goes first")
	}
}

// Both probes go while CID advertisements are held back, and carry none.
func TestExtraProbeBesideHeldCID(t *testing.T) {
	e := newExtraProbeCase(t, false)
	e.c.forwardingBlocked = true
	if err := e.c.enqueue(applicationSpace, wire.NewConnectionIDFrame{Sequence: 9, ConnectionID: []byte("heldback")}, 64); err != nil {
		t.Fatal(err)
	}
	e.pto(t)
	if got := e.send(t); !slices.Equal(got, extraProbeFrames[:2]) {
		t.Fatalf("sent %x, want %x", got, extraProbeFrames[:2])
	}
}

// Until its second probe goes, a path sends its own data only, and urgently.
func TestExtraProbeGoesFirst(t *testing.T) {
	e := newExtraProbeCase(t, true)
	c := e.c
	app := c.multipath.paths[0].application
	search, err := newMTUSearch(1452)
	if err != nil {
		t.Fatal(err)
	}
	app.mtu, app.mtuNextProbe = &search, e.now
	if !c.mayBorrow(0) || !c.mayLend(0, 1) || c.urgentOutputFirst(app) {
		t.Fatal("set up")
	}
	e.space.extraProbe = true
	if c.mayBorrow(0) || c.mayLend(0, 1) || !c.urgentOutputFirst(app) {
		t.Fatal("not first")
	}
	if b, err := e.next(e.now); err != nil || b == nil || len(b) > 100 || e.space.extraProbe {
		t.Fatal("sent", len(b), "bytes", err)
	}
}

// What a path had in flight leaves with its second probe's permission.
func TestExtraProbeForgotten(t *testing.T) {
	for name, forget := range map[string]func(*testing.T, *Conn){
		"moved": func(_ *testing.T, c *Conn) { c.multipath.paths[0].application.resetMigrationRecovery() },
		"evacuated": func(_ *testing.T, c *Conn) {
			c.evacuatePathTo(0, 1)
		},
		"released": func(_ *testing.T, c *Conn) { c.multipath.paths[0].application.space.releaseQueue() },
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

// A path left silent when another answers between its probes sends no second one.
func TestAnswerElsewhereCancelsExtraProbe(t *testing.T) {
	e := newExtraProbeCase(t, true)
	other := e.c.multipath.paths[1].application
	e.pto(t)
	e.send(t)
	e.pto(t)
	if b, err := e.next(e.now); err != nil || b == nil || !e.space.extraProbe {
		t.Fatal("set up: no second probe due", err)
	}
	other.validation.state = PathValidated
	if !e.c.avoided(e.c.multipath.paths[0].application) {
		t.Fatal("set up: the path isn't avoided")
	}
	if got := e.send(t); len(got) != 0 {
		t.Fatalf("sent %x", got)
	}
}

// probed is the item a probe starts with.
func probed(s *numberSpace, eligible func(*sendItem) bool) *sendItem {
	chosen, _ := s.nextToProbe(eligible)
	return chosen
}
