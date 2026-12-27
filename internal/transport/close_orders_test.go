package transport

import (
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// closeOrders is a server closing while it sends to an address the peer never
// validated, its writes queued: each settles when the test says so.
type closeOrders struct {
	*provisionalFixture
	s     *UDPServer
	queue []queuedClose
	size  int // of the close
	// At the validated address: bytes heard and delivered, closes delivered,
	// and whether one built after falling back to it was refused, or a second.
	heard, delivered, closes int
	gaveUp                   bool
	refusedBack              int
	refused                  int // closes to it before falling back
	// Since a close to it was last built: heard from it, and refused the first.
	heardSince, refusedSince bool
	built                    int       // closes for it
	live                     int       // of those, not refused
	next                     time.Time // when another may follow the last
}

type queuedClose struct {
	entry    *writeEntry
	size     int  // 0 for data
	fellBack bool // built after falling back
}

func newCloseOrders(t *testing.T, data bool) *closeOrders {
	f := newProvisionalFixture(t)
	if _, err := f.server.multipath.beginAbandon(0); err != nil { // path 1 is the only one
		t.Fatal(err)
	}
	f.send(f.old, wire.PingFrame{})
	f.send(f.newer, wire.PingFrame{})
	if f.a.network.remote != f.newer {
		t.Fatal("fixture: not sending to the new address")
	}
	o := &closeOrders{provisionalFixture: f, s: pipelineTestServer(&ServerEndpoint{})}
	if data {
		o.enqueue(pathTuple{f.local, f.old}, 0)
	}
	// Larger than three times a packet of the peer's, so that credit counts.
	if err := f.server.CloseWithError(1, strings.Repeat("x", 500), f.now); err != nil {
		t.Fatal(err)
	}
	c := f.server.closing
	c.until = f.now.Add(time.Hour)
	o.size = len(c.packets[0])
	return o
}

func (o *closeOrders) enqueue(to pathTuple, size int) {
	e := newWriteEntry(o.server, nil, nil, 1200, &Outbound{Conn: o.server, Local: to.local, Peer: to.remote}, packetSource{}, nil)
	o.queue = append(o.queue, queuedClose{e, size, o.back()})
	o.server.queuedWrites++
}

func (o *closeOrders) back() bool {
	return o.server.closing != nil && o.server.closing.network.remote == o.old
}

func (o *closeOrders) hear() {
	before := o.server.authenticatedPackets
	o.send2(o.old)
	if o.server.authenticatedPackets == before {
		o.t.Fatal("a packet from the validated address ignored")
	}
	o.heard += 100 // at least
	o.heardSince = true
	o.owed()
}

func (o *closeOrders) pass() {
	if _, tuple, raw, err := o.server.nextBoundMultipathPacket(o.now); err != nil {
		o.t.Fatal(err)
	} else if raw != nil {
		if tuple.remote == o.old {
			// None follows another before the interval is over unless all
			// before it were refused, nor then, before falling back, if it
			// makes up for any but the first.
			if o.now.Before(o.next) && (o.live > 0 || !o.back() && !(o.built == 1 && o.refusedSince)) {
				o.t.Fatal("another close too soon, after", o.built)
			}
			o.built++
			o.live++
			o.next = o.now.Add(o.server.closing.interval)
			o.heardSince, o.refusedSince = false, false
		}
		o.enqueue(tuple, len(raw))
	}
}

// owed fails if the validated address, heard from since its last close was
// built, isn't owed another though its first refusal came since.
func (o *closeOrders) owed() {
	if o.heardSince && o.refusedSince && !o.back() && !o.due() {
		o.t.Fatal("heard from the validated address, whose close was refused, and it isn't owed one")
	}
}

func (o *closeOrders) settle(refused bool) {
	w := o.queue[0]
	o.queue = o.queue[1:]
	done := writeCompletion{entry: w.entry, final: true}
	home := w.entry.peer == o.old
	if refused && home && w.size != 0 {
		o.live--
	}
	switch {
	case refused:
		done.err = syscall.EPERM
		if home && w.size != 0 && !o.back() {
			o.refused++
			o.refusedSince = o.built == 1
		}
		if home && o.back() {
			o.refusedBack++
			o.gaveUp = o.gaveUp || w.fellBack || o.refusedBack > 1
		}
	case home && w.size != 0:
		o.delivered += w.size
		o.closes++
	}
	due := o.due()
	o.s.settleWrite(done, o.now)
	o.server.queuedWrites--
	if due && !o.due() {
		o.t.Fatal("a settled write cancelled an answer due since", w.entry.peer, refused)
	}
	o.owed()
}

// due reports whether the validated address is owed the close.
func (o *closeOrders) due() bool {
	c := o.server.closing
	return c.answerValidated || o.back() && c.pending
}

func (o *closeOrders) tick() { o.now = o.now.Add(o.server.closing.interval) }

// drain settles what is queued: only the validated address can be written to.
func (o *closeOrders) drain() {
	for range 2 {
		for len(o.queue) != 0 {
			o.settle(o.queue[0].entry.peer != o.old)
		}
		o.tick()
		o.pass()
	}
	for len(o.queue) != 0 {
		o.settle(o.queue[0].entry.peer != o.old)
	}
}

// In whatever order packets arrive and queued writes leave or are refused, a
// closing server doesn't lose its close while an address can be written to,
// and sends no more than its limit where it answers.
func TestCloseInEveryOrder(t *testing.T) {
	const actions = "VNpdrt" // hear validated, hear new, send pass, deliver, refuse, tick
	const depth = 4          // all orders of 6 (30 s) held too
	runs, fellBack := 0, 0
	var walk func(order string, data bool)
	run := func(order string, data bool) (queued int) {
		runs++
		o := newCloseOrders(t, data)
		for _, a := range order {
			switch a {
			case 'V':
				o.hear()
			case 'N':
				o.send2(o.newer)
			case 'p':
				o.pass()
			case 'd', 'r':
				o.settle(a == 'r')
			case 't':
				o.tick()
			}
		}
		queued = len(o.queue)
		check := func(what string, ok bool) {
			if !ok {
				t.Fatalf("%s: order %q, data %v: heard %d, delivered %d in %d closes", what, order, data, o.heard, o.delivered, o.closes)
			}
		}
		limit := func() {
			// A packet is under 150 bytes.
			check("over the limit", o.delivered <= o.size+3*(o.heard+o.heard/2))
		}
		limit()
		o.send2(o.newer) // so that a close goes there and is refused, credit allowing
		o.drain()
		if o.back() {
			fellBack++
		}
		check("connection lost", !o.server.closed)
		check("no close for a quiet peer", o.closes > 0 || o.gaveUp || o.refused > 0 && !o.back())
		limit()
		before := o.closes
		o.tick() // not too soon for another
		o.hear()
		o.hear()
		o.drain()
		check("no answer", o.closes > before)
		limit()
		return queued
	}
	walk = func(order string, data bool) {
		queued := run(order, data)
		if len(order) == depth {
			return
		}
		for _, a := range actions {
			if (a == 'd' || a == 'r') && queued == 0 {
				continue
			}
			walk(order+string(a), data)
		}
	}
	walk("", false)
	walk("", true)
	// Longer: the first close is refused once a second is on its way, which
	// is delivered. That must not bring a third before its interval.
	run("ptVVprdVVp", false)
	// Two closes there, A and B, and one to the new address, N, refused so
	// that the close falls back: B is still queued then, or both are.
	for _, order := range []string{
		"pNptVVprrpd",      // A N B: A and N refused, B delivered
		"pNptVVprrprp",     // all refused
		"pNptVVprrVVpd",    // B delivered after the peer is heard again
		"pNptVVptVVpdrrpd", // A N B C: B refused after falling back, C delivered
		"pNptVVprrtVVprpd", // B refused after an answer sent since falling back
	} {
		run(order, false)
	}
	if fellBack < runs/2 {
		t.Fatal("fixture: only", fellBack, "of", runs, "orders fell back")
	}
	t.Log(runs, "orders,", fellBack, "falling back")
}
