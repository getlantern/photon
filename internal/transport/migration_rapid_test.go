package transport

import (
	"fmt"
	"math/rand/v2"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// rapidLink carries packets between a moving client and its server with a
// delay each way. A packet to an address the client has left is lost.
type rapidLink struct {
	t       *testing.T
	c, s    *Conn
	now     time.Time
	delay   time.Duration
	open    map[netip.AddrPort]bool // the client's sockets
	flights []rapidFlight
	// drop, if set, loses a packet instead of sending it.
	drop func(raw []byte, client netip.AddrPort, toServer bool) bool
}

type rapidFlight struct {
	at       time.Time
	raw      []byte
	client   netip.AddrPort
	toServer bool
}

func newRapidLink(t *testing.T, v wire.Version, delay time.Duration) *rapidLink {
	params := streamParameters()
	params.ActiveConnectionIDLimit = 4 // as the public API advertises
	c, s := testPair(t, v, params)
	drivePair(t, c, s, false, false)
	if err := c.activateBasePath(probeClient, probeServer); err != nil {
		t.Fatal(err)
	}
	if err := s.activateBasePath(probeServer, probeClient); err != nil {
		t.Fatal(err)
	}
	c.peerParams.DisableActiveMigration = false
	s.config.allowCandidateMigration, s.config.allowFreshCIDMigration, s.config.allowIPMigration = true, true, true
	return &rapidLink{t: t, c: c, s: s, now: time.Unix(101, 0), delay: delay, open: map[netip.AddrPort]bool{probeClient: true}}
}

// step runs one millisecond: arrivals, timers, then what each end sends.
func (l *rapidLink) step() {
	l.t.Helper()
	l.now = l.now.Add(time.Millisecond)
	for len(l.flights) > 0 && !l.flights[0].at.After(l.now) {
		f := l.flights[0]
		l.flights = l.flights[1:]
		to, local, remote := l.s, probeServer, f.client
		if !f.toServer {
			if !l.open[f.client] {
				continue
			}
			to, local, remote = l.c, f.client, probeServer
		}
		if err := to.handleBoundMultipathPacket(f.raw, local, remote, l.now); err != nil {
			l.t.Fatal(err)
		}
	}
	for _, from := range []*Conn{l.c, l.s} {
		if err := from.HandleTimeout(l.now); err != nil {
			l.t.Fatal(err)
		}
		for {
			_, tuple, raw, err := from.nextBoundMultipathPacket(l.now)
			if err != nil {
				l.t.Fatal(err)
			}
			if raw == nil {
				break
			}
			f := rapidFlight{at: l.now.Add(l.delay), raw: clone(raw), client: tuple.local, toServer: from == l.c}
			if !f.toServer {
				f.client = tuple.remote
			}
			if l.drop == nil || !l.drop(f.raw, f.client, f.toServer) {
				l.flights = append(l.flights, f)
			}
		}
	}
}

// move takes the client to local as Migrate does. It reports how long the
// server took to answer, and whether it did: if not, the client stays where it
// was.
func (l *rapidLink) move(local netip.AddrPort) (time.Duration, bool) {
	l.t.Helper()
	start := l.now
	old := l.c.multipath.path(0).application.network.local
	l.open[local] = true
	candidate, err := l.c.prepareLocalMigration(0, local, l.now)
	for ; err == errPathCIDCapacity && l.now.Sub(start) < 5*time.Second; candidate, err = l.c.prepareLocalMigration(0, local, l.now) {
		l.step()
	}
	if err == errPathCIDCapacity {
		delete(l.open, local)
		return l.now.Sub(start), false
	}
	if err != nil {
		l.t.Fatal(local, err)
	}
	for candidate.validation.state != PathValidated {
		if candidate.validation.state == PathValidationFailed {
			if l.c.multipath.path(0).application.ownsLocalMigration(candidate) {
				if err := l.c.cancelLocalMigration(0, candidate); err != nil {
					l.t.Fatal(err)
				}
			}
			delete(l.open, local)
			return l.now.Sub(start), false
		}
		l.step()
	}
	if err := l.c.commitLocalMigration(0, candidate, l.now); err != nil {
		l.t.Fatal(local, err)
	}
	delete(l.open, old)
	return l.now.Sub(start), true
}

// A client may move on as soon as the server has answered at its new address,
// before the server has validated that address, or heard which connection IDs
// it may replace. Each move costs both ends an ID, so each has to learn of the
// other's from the packets that make the next move, or they run out: the
// server then can't answer anywhere, and the connection is lost.
func TestRapidMigrations(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		for _, delay := range []time.Duration{2 * time.Millisecond, 10 * time.Millisecond, 100 * time.Millisecond} {
			for _, pause := range []int{0, 1, 10, 50} {
				t.Run(fmt.Sprintf("%s/%s/pause=%dms", v, delay, pause), func(t *testing.T) {
					l := newRapidLink(t, v, delay)
					id, err := l.c.OpenStream(false)
					if err != nil {
						t.Fatal(err)
					}
					var last netip.AddrPort
					for n := range 60 {
						if _, err := l.c.WriteStream(id, make([]byte, 100), false); err != nil {
							t.Fatal(err)
						}
						last = netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, byte(10 + n%3)}), uint16(5000+n))
						// The server may need a round trip for an ID to
						// answer with, and its answers are paced.
						if took, ok := l.move(last); !ok || took > 6*delay+20*time.Millisecond {
							t.Fatalf("move %d took %s, answered: %v", n, took, ok)
						}
						for range pause {
							l.step()
						}
					}
					for range 6*int(delay/time.Millisecond) + 50 {
						l.step()
					}
					app := l.s.multipath.path(0).application
					if app.migration == nil || app.migration.validated.remote != last {
						t.Fatal("the server didn't settle on the client's last address")
					}
				})
			}
		}
	}
}

// Packet loss can fail a move halfway, with the server at an address the
// client gave up, and spend IDs neither end hears of. Whatever is lost, the
// connection must come back.
func TestRapidMigrationsWithLoss(t *testing.T) {
	const seeds, moves = 24, 30
	failed := 0
	for seed := range uint64(seeds) {
		l := newRapidLink(t, wire.Version1, 10*time.Millisecond)
		random := rand.New(rand.NewPCG(seed, 1))
		l.drop = func([]byte, netip.AddrPort, bool) bool { return random.IntN(100) < 12 }
		id, err := l.c.OpenStream(false)
		if err != nil {
			t.Fatal(err)
		}
		at := probeClient
		for n := range moves {
			if _, err := l.c.WriteStream(id, make([]byte, 100), false); err != nil {
				t.Fatal(err)
			}
			next := netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, byte(10 + n%3)}), uint16(5000+n))
			if _, ok := l.move(next); ok {
				at = next
			} else {
				failed++
			}
			for range random.IntN(40) {
				l.step()
			}
		}
		l.drop = nil
		settled := func() bool {
			app := l.s.multipath.path(0).application
			return *app.network == (pathTuple{probeServer, at}) && (app.migration == nil || app.migration.validated.remote == at) && !l.c.HasOutstanding()
		}
		start := l.now
		for !settled() && l.now.Sub(start) < 15*time.Second {
			l.step()
		}
		if !settled() {
			t.Fatalf("seed %d: the server never came back to the client's address", seed)
		}
	}
	// A move gives up after three probes, each needing two packets to arrive:
	// about 1 in 90 of them.
	if failed > seeds*moves/30 {
		t.Fatalf("%d of %d moves failed", failed, seeds*moves)
	}
	t.Logf("%d of %d moves failed", failed, seeds*moves)
}

// probeFrames authenticates raw at to and returns its frames but padding.
func probeFrames(t *testing.T, to *Conn, raw []byte, now time.Time) (frames []wire.Frame) {
	t.Helper()
	decoded, err := to.authenticateMultipathPacket(raw, now)
	if err != nil || decoded == nil {
		t.Fatal("probe not authenticated", err)
	}
	for _, f := range decoded.packet.frames {
		if f.Type() != 0 {
			frames = append(frames, f)
		}
	}
	return frames
}

// newIDs returns the sequence numbers of the connection IDs frames issue for
// path id, and the types of the other frames.
func newIDs(t *testing.T, id uint64, frames []wire.Frame) (sequences []uint64, others []uint64) {
	t.Helper()
	for _, f := range frames {
		switch f := f.(type) {
		case wire.NewConnectionIDFrame:
			if id != 0 {
				t.Fatal("path-zero ID in another path's probe")
			}
			sequences = append(sequences, f.Sequence)
		case wire.PathNewConnectionIDFrame:
			if f.PathID != id {
				t.Fatal("ID for path", f.PathID)
			}
			sequences = append(sequences, f.Sequence)
		default:
			others = append(others, f.Type())
		}
	}
	return sequences, others
}

// A server short of IDs retires some, and that can reach a client whose probe
// it can't answer yet. The replacements go out at once, on the new address:
// the client's ordinary output is held, and its next challenge a second away.
func TestMigrateOffersNewIDsAtOnce(t *testing.T) {
	for _, id := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("path=%d", id), func(t *testing.T) {
			var c, s *Conn
			local := probeClient
			if id == 0 {
				l := newRapidLink(t, wire.Version1, time.Millisecond)
				c, s = l.c, l.s
			} else {
				c, s, _, local = migrationLifecyclePair(t, wire.Version1)
				c.peerParams.DisableActiveMigration = false
				c.multipath.path(1).application.validation.state = PathValidated
			}
			state := c.multipath.path(id)
			remote := state.application.network.remote
			next := netip.MustParseAddrPort("192.0.2.10:5000")
			now := time.Unix(101, 0)
			toClient := func(f wire.Frame) {
				t.Helper()
				if err := s.queueFrameOnPath(id, f); err != nil {
					t.Fatal(err)
				}
				raw, err := s.nextPacketOnPath(id, now)
				if err != nil || raw == nil {
					t.Fatal("nothing sent", err)
				}
				if err := c.handleBoundMultipathPacket(raw, local, remote, now); err != nil {
					t.Fatal(err)
				}
			}
			toClient(wire.PingFrame{}) // now the server has used an ID
			if len(state.local.observed) != 1 {
				t.Fatal("IDs in use:", state.local.observed)
			}
			if _, err := c.prepareLocalMigration(id, next, now); err != nil {
				t.Fatal(err)
			}
			raw, _, err := c.nextLocalMigrationProbe(id, now)
			if err != nil || raw == nil {
				t.Fatal("no first probe", err)
			}
			offered, others := newIDs(t, id, probeFrames(t, s, raw, now))
			ack := uint64(0x02)
			if id != 0 {
				ack = 0x3e
			}
			// The ACK is of the PING: the held output can't carry it.
			if fmt.Sprint(others) != fmt.Sprint([]uint64{0x1a, 0x01, ack}) {
				t.Fatalf("first probe's other frames: %x", others)
			}
			for _, seq := range offered {
				if len(state.local.active[seq].cid) == 0 || !state.local.active[seq].hasToken {
					t.Fatal("offered an ID that wasn't issued in a frame:", seq)
				}
				if _, used := state.local.observed[seq]; used {
					t.Fatal("offered an ID the server uses:", seq)
				}
			}
			if len(offered) == 0 {
				t.Fatal("first probe offers no IDs")
			}
			if raw, _, err := c.nextLocalMigrationProbe(id, now); err != nil || raw != nil {
				t.Fatal("a second probe with nothing new", err)
			}

			// The server retires one of them, on the path's established tuple.
			var retire wire.Frame = wire.RetireConnectionIDFrame{Sequence: offered[0]}
			if id != 0 {
				retire = wire.PathRetireConnectionIDFrame{PathID: id, Sequence: offered[0]}
			}
			now = now.Add(time.Millisecond)
			toClient(retire)
			raw, tuple, err := c.nextLocalMigrationProbe(id, now)
			if err != nil || raw == nil || tuple.local != next || len(raw) != minimumQUICMTU {
				t.Fatal("the replacement wasn't offered at once", tuple, len(raw), err)
			}
			again, others := newIDs(t, id, probeFrames(t, s, raw, now))
			if fmt.Sprint(others) != fmt.Sprint([]uint64{0x01, ack}) {
				t.Fatalf("the offer's other frames: %x", others)
			}
			fresh := false
			for _, seq := range again {
				if seq == offered[0] {
					t.Fatal("offered a retired ID")
				}
				if seq > offered[len(offered)-1] {
					fresh = true
					// The server may answer to it at once.
					if !state.local.accept(state.local.active[seq].cid) {
						t.Fatal("an offered ID isn't accepted")
					}
				}
			}
			if !fresh {
				t.Fatal("no replacement among", again)
			}
			if raw, _, err := c.nextLocalMigrationProbe(id, now); err != nil || raw != nil {
				t.Fatal("the offer was repeated", err)
			}
		})
	}
}

// A probe that mustn't nominate its address carries only probing frames (RFC
// 9000 §9.1), and the multipath frame for a new ID isn't one.
func TestStagedProbeOffersOnlyProbingFrames(t *testing.T) {
	for _, id := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("path=%d", id), func(t *testing.T) {
			var c, s *Conn
			if id == 0 {
				l := newRapidLink(t, wire.Version1, time.Millisecond)
				c, s = l.c, l.s
			} else {
				c, s, _, _ = migrationLifecyclePair(t, wire.Version1)
				c.peerParams.DisableActiveMigration = false
				c.multipath.path(1).application.validation.state = PathValidated
			}
			now := time.Unix(101, 0)
			if _, err := c.prepareLocalPathProbe(id, netip.MustParseAddrPort("192.0.2.10:5000"), now); err != nil {
				t.Fatal(err)
			}
			raw, _, err := c.nextLocalMigrationProbe(id, now)
			if err != nil || raw == nil {
				t.Fatal("no probe", err)
			}
			frames := probeFrames(t, s, raw, now)
			for _, f := range frames {
				if !wire.ProbingFrame(f) {
					t.Fatalf("non-probing frame %x", f.Type())
				}
			}
			if ids, _ := newIDs(t, id, frames); (len(ids) > 0) != (id == 0) {
				t.Fatal("IDs offered:", ids)
			}
		})
	}
}

// The server's answer repeats the RETIREs the client hasn't acknowledged, and
// the IDs the client hasn't used, but only where the client has moved to, and
// only in a full-size packet.
func TestMigrationAnswerRepeatsRetirements(t *testing.T) {
	for _, mode := range []string{"moved", "probed", "small"} {
		t.Run(mode, func(t *testing.T) {
			l := newRapidLink(t, wire.Version1, time.Millisecond)
			c, s, now := l.c, l.s, l.now
			if err := s.RotatePeerID(); err != nil {
				t.Fatal(err)
			}
			if raw, err := s.nextPacketOnPath(0, now); err != nil || raw == nil {
				t.Fatal("no retirement sent", err) // and lost
			}
			next := netip.MustParseAddrPort("192.0.2.10:5000")
			prepare := c.prepareLocalMigration
			if mode == "probed" {
				prepare = c.prepareLocalPathProbe
			}
			if _, err := prepare(0, next, now); err != nil {
				t.Fatal(err)
			}
			raw, _, err := c.nextLocalMigrationProbe(0, now)
			if err != nil || raw == nil {
				t.Fatal("no probe", err)
			}
			if err := s.handleBoundMultipathPacket(raw, probeServer, next, now); err != nil {
				t.Fatal(err)
			}
			if mode == "small" {
				app := s.multipath.path(0).application
				app.budget.credit = 200
				app.migration.candidate.budget.credit = 200
			}
			raw, tuple, err := s.nextMigrationProbe(0, now)
			if err != nil || raw == nil || tuple.remote != next {
				t.Fatal("no answer", tuple, err)
			}
			if (len(raw) == minimumQUICMTU) != (mode != "small") {
				t.Fatal("answer of", len(raw), "bytes")
			}
			retires, ids := 0, 0
			for _, f := range probeFrames(t, c, raw, now) {
				switch f.Type() {
				case 0x19:
					retires++
				case 0x18:
					ids++
				}
			}
			if (ids > 0) != (mode == "moved") {
				t.Fatal("answer offers", ids, "IDs")
			}
			if want := map[string]int{"moved": 1}[mode]; retires != want {
				t.Fatal("answer retires", retires, "IDs, want", want)
			}
		})
	}
}

// A Migrate the server doesn't answer has it replace every ID it holds: it may
// have none it can use at the new address, and no way to say so.
func TestUnansweredMigrateRenewsIDs(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("staged=%v", staged), func(t *testing.T) {
			l := newRapidLink(t, wire.Version1, time.Millisecond)
			c, s, now := l.c, l.s, l.now
			next := netip.MustParseAddrPort("192.0.2.10:5000")
			prepare := c.prepareLocalMigration
			if staged {
				prepare = c.prepareLocalPathProbe
			}
			candidate, err := prepare(0, next, now)
			if err != nil {
				t.Fatal(err)
			}
			local := c.multipath.path(0).local
			highest := local.highest
			probe := func() (raw []byte, floor uint64, ids int) {
				t.Helper()
				raw, _, err := c.nextLocalMigrationProbe(0, now)
				if err != nil || raw == nil {
					t.Fatal("no probe", err)
				}
				for _, f := range probeFrames(t, s, raw, now) {
					if f, ok := f.(wire.NewConnectionIDFrame); ok {
						ids++
						floor = max(floor, f.RetirePriorTo)
					}
				}
				return raw, floor, ids
			}
			if _, floor, _ := probe(); floor != 0 {
				t.Fatal("the first probe retires IDs before", floor)
			}
			queued := c.queuedBytes
			now = candidate.validation.next
			raw, floor, ids := probe()
			if staged {
				// The connection works without this path.
				if floor != 0 || local.highest != highest {
					t.Fatal("a staged probe replaced the IDs")
				}
				return
			}
			if floor != highest+1 || ids != 4 || c.queuedBytes == queued {
				t.Fatalf("retires before %d, want %d, with %d new IDs, queued %d bytes", floor, highest+1, ids, c.queuedBytes-queued)
			}
			// Not again before the server has retired those (RFC 9000 §5.1.2).
			highest = local.highest
			now = candidate.validation.next
			if _, again, _ := probe(); again != floor || local.highest != highest {
				t.Fatal("replaced the IDs twice")
			}

			// A server whose IDs are all spent can answer again.
			peers := s.multipath.path(0).peer
			for seq, id := range peers.active {
				id.used = true
				if seq != peers.current {
					id.reservation = spentMigrationID
				}
				peers.setActive(seq, id)
			}
			if err := s.handleBoundMultipathPacket(raw, probeServer, next, now); err != nil {
				t.Fatal(err)
			}
			if raw, tuple, err := s.nextMigrationProbe(0, now); err != nil || raw == nil || tuple.remote != next {
				t.Fatal("the server still can't answer", tuple, err)
			}
			for seq := range peers.active {
				if seq < floor {
					t.Fatal("the server kept ID", seq)
				}
			}
		})
	}
}

// The ACK of an answer that repeated RETIREs settles them, and comes with the
// client's next probe if it moves on at once.
func TestRepeatedRetirementsAcknowledged(t *testing.T) {
	l := newRapidLink(t, wire.Version1, time.Millisecond)
	c, s, now := l.c, l.s, l.now
	if err := s.RotatePeerID(); err != nil {
		t.Fatal(err)
	}
	if raw, err := s.nextPacketOnPath(0, now); err != nil || raw == nil {
		t.Fatal("no retirement sent", err) // and lost
	}
	if s.retiresOutstanding[0] != 1 {
		t.Fatal("outstanding", s.retiresOutstanding)
	}
	var candidate *migrationCandidate
	exchange := func(local netip.AddrPort) {
		t.Helper()
		now = now.Add(20 * time.Millisecond)
		var err error
		if candidate, err = c.prepareLocalMigration(0, local, now); err != nil {
			t.Fatal(err)
		}
		raw, _, err := c.nextLocalMigrationProbe(0, now)
		if err != nil || raw == nil {
			t.Fatal("no probe", err)
		}
		if err := s.handleBoundMultipathPacket(raw, probeServer, local, now); err != nil {
			t.Fatal(err)
		}
	}
	first, second := netip.MustParseAddrPort("192.0.2.10:5000"), netip.MustParseAddrPort("192.0.2.11:5000")
	exchange(first)
	raw, tuple, err := s.nextMigrationProbe(0, now)
	if err != nil || raw == nil || tuple.remote != first {
		t.Fatal("no answer", err)
	}
	if err := c.handleBoundMultipathPacket(raw, first, probeServer, now); err != nil {
		t.Fatal(err)
	}
	if err := c.commitLocalMigration(0, candidate, now); err != nil {
		t.Fatal(err)
	}
	before := s.queuedBytes
	exchange(second) // nothing else sent from first
	if s.retiresOutstanding[0] != 0 || s.queuedBytes >= before {
		t.Fatal("outstanding", s.retiresOutstanding, "queued", s.queuedBytes, "from", before)
	}
	if n := len(s.multipath.path(0).application.retireRepeats); n != 0 {
		t.Fatal("still remembered:", n)
	}
}

// The handshake's ID was never issued in a frame, and has no token to repeat.
func TestUnusedByPeerLeavesHandshakeID(t *testing.T) {
	l := newLocalIDs([]byte{1, 2, 3, 4})
	if _, err := l.issue(4); err != nil {
		t.Fatal(err)
	}
	ids, _ := newIDs(t, 0, l.unusedByPeer(0, false))
	if fmt.Sprint(ids) != "[1 2 3]" {
		t.Fatal("offered", ids)
	}
}

// A packet that repeats RETIREs on a socket the client only probes from is
// acknowledged, but not if it carries data, which the client doesn't take
// there: the server must send that again.
func TestProbedSocketAcknowledgesOnlyWholePackets(t *testing.T) {
	for _, data := range []bool{false, true} {
		t.Run(fmt.Sprintf("data=%v", data), func(t *testing.T) {
			l := newRapidLink(t, wire.Version1, time.Millisecond)
			c, s, now := l.c, l.s, l.now
			next := netip.MustParseAddrPort("192.0.2.10:5000")
			if _, err := c.prepareLocalMigration(0, next, now); err != nil {
				t.Fatal(err)
			}
			unused := c.multipath.path(0).local.unusedByPeer(0, true)[0].(wire.NewConnectionIDFrame).Sequence
			payload, err := (wire.RetireConnectionIDFrame{Sequence: unused}).Append(nil)
			if err != nil {
				t.Fatal(err)
			}
			if data {
				if payload, err = (wire.StreamFrame{StreamID: 1, Data: []byte("kept back"), Fin: true}).Append(payload); err != nil {
					t.Fatal(err)
				}
			}
			pn := s.multipath.path(0).application.space.nextPN
			raw := sealPathPayload(t, s.writeKeys(applicationSpace), s.peerCID, 0, pn, payload)
			if err := c.handleBoundMultipathPacket(raw, next, probeServer, now); err != nil {
				t.Fatal(err)
			}
			if _, active := c.multipath.path(0).local.active[unused]; active {
				t.Fatal("the RETIRE wasn't taken")
			}
			if got := receivedPacketNumber(c.multipath.path(0).application.space.received, pn); got == data {
				t.Fatal("acknowledges the packet:", got)
			}
		})
	}
}

// Data can fill the window a client starts with after a move before the
// server's challenge comes in. The answer still goes out: the server's ACKs,
// which would free the window, may go to the old address until it does.
func TestChallengeAnsweredWithDataWaiting(t *testing.T) {
	l := newRapidLink(t, wire.Version1, time.Millisecond)
	c, s, now := l.c, l.s, l.now
	next := netip.MustParseAddrPort("192.0.2.10:5000")
	candidate, err := c.prepareLocalMigration(0, next, now)
	if err != nil {
		t.Fatal(err)
	}
	probe, _, err := c.nextLocalMigrationProbe(0, now)
	if err != nil || probe == nil {
		t.Fatal("no probe", err)
	}
	if err := s.handleBoundMultipathPacket(probe, probeServer, next, now); err != nil {
		t.Fatal(err)
	}
	answer, _, err := s.nextMigrationProbe(0, now)
	if err != nil || answer == nil {
		t.Fatal("no answer", err)
	}
	if err := c.handleBoundMultipathPacket(answer, next, probeServer, now); err != nil {
		t.Fatal(err)
	}
	app := c.multipath.path(0).application
	if app.responseRoom {
		t.Fatal("room kept before the move")
	}
	if err := c.commitLocalMigration(0, candidate, now); err != nil {
		t.Fatal(err)
	}
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	for i, f := range []wire.Frame{wire.MaxDataFrame{Maximum: 100_000}, wire.MaxStreamDataFrame{StreamID: id, Maximum: 100_000}} {
		if err := c.handleBoundMultipathPacket(makePeerPacket(t, s, applicationSpace, uint64(900+i), f), next, probeServer, now); err != nil {
			t.Fatal(err)
		}
	}
	for range 50 {
		if n, err := c.WriteStream(id, make([]byte, 1000), false); err != nil || n != 1000 {
			t.Fatal("wrote", n, err)
		}
	}
	send := func() []byte {
		t.Helper()
		for range 200 { // past any pacing
			now = now.Add(time.Millisecond)
			raw, err := c.nextPacketOnPath(0, now)
			if err != nil {
				t.Fatal(err)
			}
			if raw != nil {
				return raw
			}
		}
		return nil
	}
	var last []byte
	for raw := send(); raw != nil; raw = send() {
		last = raw
	}
	if last == nil || app.sent.BytesInFlight+responseRoomBytes+1200 <= app.congestion.Window() {
		t.Fatal("window not filled:", app.sent.BytesInFlight, "of", app.congestion.Window())
	}
	for i := range 2 {
		challenge := makePeerPacket(t, s, applicationSpace, uint64(1000+i), wire.PathChallengeFrame{Data: [8]byte{byte(i + 1)}})
		if err := c.handleBoundMultipathPacket(challenge, next, probeServer, now); err != nil {
			t.Fatal(err)
		}
		raw := send()
		if raw == nil {
			t.Fatal("challenge", i, "not answered")
		}
		packet, err := s.authenticateMultipathPacket(raw, now)
		if err != nil || packet == nil {
			t.Fatal(err)
		}
		if f, ok := packet.packet.frames[0].(wire.PathResponseFrame); !ok || f.Data[0] != byte(i+1) {
			t.Fatalf("sent %+v", packet.packet.frames[0])
		}
	}
	if app.sent.BytesInFlight > app.congestion.Window() {
		t.Fatal("more in flight than the window:", app.sent.BytesInFlight)
	}
	// An ACK for something sent since the move ends it.
	if !app.responseRoom {
		t.Fatal("room given up early")
	}
	ack := makePeerPacket(t, s, applicationSpace, 1010, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: app.space.nextPN - 1, Largest: app.space.nextPN - 1}}})
	if err := c.handleBoundMultipathPacket(ack, next, probeServer, now); err != nil {
		t.Fatal(err)
	}
	if app.responseRoom {
		t.Fatal("room still kept")
	}
}

// What the server sent to an address before it learned that the client had left
// still counts, for as long as it may take to arrive. That goes for each of two
// quick moves.
func TestLatePacketsAtLeftAddress(t *testing.T) {
	l := newRapidLink(t, wire.Version1, time.Millisecond)
	c, s := l.c, l.s
	second, third := netip.MustParseAddrPort("192.0.2.10:5000"), netip.MustParseAddrPort("192.0.2.11:5000")
	id, err := s.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	app := c.multipath.path(0).application
	pn, offset := uint64(1000), uint64(0)
	receive := func(local netip.AddrPort, taken bool, frames ...wire.Frame) {
		t.Helper()
		pn++
		data := []byte(fmt.Sprint(pn)) // four digits
		raw := makePeerPacket(t, s, applicationSpace, pn, append(frames, wire.StreamFrame{StreamID: id, Offset: offset, Data: data})...)
		before := app.space.received.Expected()
		if err := c.handleBoundMultipathPacket(raw, local, probeServer, l.now); err != nil {
			t.Fatal(err)
		}
		if got := app.space.received.Expected() != before; got != taken {
			t.Fatalf("taken: %v", got)
		}
		if !taken {
			return
		}
		got := make([]byte, 2*len(data))
		if n, err := c.ReadStream(id, got); err != nil || string(got[:n]) != string(data) {
			t.Fatalf("read %q, %v", got[:n], err)
		}
		offset += uint64(len(data))
	}
	move := func(to netip.AddrPort) {
		t.Helper()
		candidate, err := c.prepareLocalMigration(0, to, l.now)
		if err != nil {
			t.Fatal(err)
		}
		if raw, _, err := c.nextLocalMigrationProbe(0, l.now); err != nil || raw == nil {
			t.Fatal("no probe", err)
		}
		candidate.validation.state = PathValidated
		if err := c.commitLocalMigration(0, candidate, l.now); err != nil {
			t.Fatal(err)
		}
	}
	receive(second, false) // not an address of the client's
	move(second)
	receive(probeClient, true)
	if !app.space.ackPending {
		t.Fatal("not acknowledged")
	}
	receive(third, false)
	receive(probeClient, false, wire.PathChallengeFrame{Data: [8]byte{1}})
	if app.hasPathResponse() {
		t.Fatal("answered a challenge at the address it left")
	}
	// An ACK from before the move is no trouble. A later one would mix the RTTs.
	ack := func(largest uint64) wire.Frame {
		return wire.AckFrame{Ranges: []wire.AckRange{{Smallest: largest, Largest: largest}}}
	}
	receive(probeClient, true, ack(app.movedPN-1))
	if err := c.queueFrameOnPath(0, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	for app.sent.BytesInFlight == 0 {
		l.now = l.now.Add(time.Millisecond)
		if _, err := c.nextPacketOnPath(0, l.now); err != nil || !app.takesLate(app.left[0].tuple, l.now) {
			t.Fatal("no PING sent", err)
		}
	}
	receive(probeClient, false, ack(app.space.nextPN-1))
	if app.sent.RTT.Sampled || app.sent.BytesInFlight == 0 {
		t.Fatal("took the ACK")
	}
	receive(second, true, ack(app.space.nextPN-1))
	// The next move comes late in that time. The server may still send to the
	// first address, not having followed at all.
	first := app.left[0].until
	l.now = first.Add(-time.Nanosecond)
	candidate, err := c.prepareLocalMigration(0, third, l.now)
	if err != nil {
		t.Fatal(err)
	}
	if raw, _, err := c.nextLocalMigrationProbe(0, l.now); err != nil || raw == nil {
		t.Fatal("no probe", err)
	}
	// An answer counts though the packet doesn't, also to a check of the path.
	receive(probeClient, false, ack(app.space.nextPN-1), wire.PathResponseFrame{Data: candidate.validation.probes[0].token})
	if candidate.validation.state != PathValidated {
		t.Fatal("answer ignored")
	}
	check := wire.PathChallengeFrame{Data: [8]byte{7}}
	validated := *app.validation
	*app.validation = pathValidation{state: PathValidating, interval: time.Second}
	app.validation.recordSentTo(check, 1200, l.now, *app.network)
	receive(probeClient, false, ack(app.space.nextPN-1), wire.PathResponseFrame{Data: check.Data})
	if app.validation.state != PathValidated {
		t.Fatal("answer to the path's own challenge ignored")
	}
	*app.validation = validated
	if err := c.commitLocalMigration(0, candidate, l.now); err != nil {
		t.Fatal(err)
	}
	last := app.left[1].until
	if !last.After(first) {
		t.Fatal("no later deadline")
	}
	l.now = last.Add(-time.Nanosecond)
	receive(probeClient, true)
	receive(second, true)
	l.now = last
	receive(probeClient, false)
	receive(second, false)
	receive(third, true)
}

// A client that keeps moving listens on few of the addresses it left, and on
// none twice.
func TestLeftAddressesBounded(t *testing.T) {
	a := newPathApplication(0)
	now := time.Unix(101, 0)
	for i := range 3 * maxLeftTuples {
		a.network = &pathTuple{local: netip.AddrPortFrom(probeClient.Addr(), uint16(5000+i)), remote: probeServer}
		for range 2 {
			a.leave(now.Add(time.Second), now)
		}
	}
	if len(a.left) != maxLeftTuples || a.left[maxLeftTuples-1].tuple != *a.network {
		t.Fatal(a.left)
	}
	// Left once more, for less time: the earlier departure still counts.
	a.leave(now.Add(time.Millisecond), now)
	if got := a.left[maxLeftTuples-1].until; !got.Equal(now.Add(time.Second)) {
		t.Fatal("shortened to", got.Sub(now))
	}
	a.leave(now.Add(3*time.Second), now.Add(2*time.Second))
	if len(a.left) != 1 {
		t.Fatal("expired ones kept:", a.left)
	}
}

// The server may not follow to a slower path before it has validated it, so
// that path's round trips count too.
func TestLeftAddressAllowsForNewPath(t *testing.T) {
	var left [2]time.Duration
	for i, rtt := range []time.Duration{0, 300 * time.Millisecond} {
		l := newRapidLink(t, wire.Version1, time.Millisecond)
		next := netip.MustParseAddrPort("192.0.2.10:5000")
		candidate, err := l.c.prepareLocalMigration(0, next, l.now)
		if err != nil {
			t.Fatal(err)
		}
		probe, _, err := l.c.nextLocalMigrationProbe(0, l.now)
		if err != nil || probe == nil {
			t.Fatal("no probe", err)
		}
		if err := l.s.handleBoundMultipathPacket(probe, probeServer, next, l.now); err != nil {
			t.Fatal(err)
		}
		answer, _, err := l.s.nextMigrationProbe(0, l.now)
		if err != nil || answer == nil {
			t.Fatal("no answer", err)
		}
		l.now = l.now.Add(rtt)
		if err := l.c.handleBoundMultipathPacket(answer, next, probeServer, l.now); err != nil {
			t.Fatal(err)
		}
		if err := l.c.commitLocalMigration(0, candidate, l.now); err != nil {
			t.Fatal(err)
		}
		left[i] = l.c.multipath.path(0).application.left[0].until.Sub(l.now)
	}
	if left[1]-left[0] != 600*time.Millisecond {
		t.Fatal("kept for", left)
	}
}

// A path left before its first RTT sample is waited for by what its probe took,
// and no less than the path before it, which the server may still be using.
func TestLeftWaitWithoutSample(t *testing.T) {
	c := newRapidLink(t, wire.Version1, time.Millisecond).c
	app := c.multipath.path(0).application
	wait := func(sampled, probed time.Duration) time.Duration {
		app.sent.RTT = recovery.NewRTT()
		if sampled > 0 {
			app.sent.RTT.Update(sampled, 0, 0, true)
		}
		app.probedRTT = probed
		return c.leftWait(app)
	}
	fast := wait(10*time.Millisecond, 0)
	slow := wait(0, 400*time.Millisecond)
	if fast > 400*time.Millisecond || slow < 1200*time.Millisecond {
		t.Fatal("waits", fast, slow)
	}
	if got := wait(0, 10*time.Millisecond); got != slow {
		t.Fatal("waits", got, "not", slow)
	}
	if got := wait(10*time.Millisecond, 0); got != fast {
		t.Fatal("waits", got, "not", fast)
	}
}
