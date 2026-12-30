package transport

import (
	"fmt"
	"net/netip"
	"testing"
	"time"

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

// move takes the client to local as Migrate does, and reports how long the
// server took to answer.
func (l *rapidLink) move(local netip.AddrPort) time.Duration {
	l.t.Helper()
	start := l.now
	old := l.c.multipath.path(0).application.network.local
	l.open[local] = true
	candidate, err := l.c.prepareLocalMigration(0, local, l.now)
	for ; err == errPathCIDCapacity && l.now.Sub(start) < 3*time.Second; candidate, err = l.c.prepareLocalMigration(0, local, l.now) {
		l.step()
	}
	if err != nil {
		l.t.Fatal(local, err)
	}
	for candidate.validation.state != PathValidated {
		if candidate.validation.state == PathValidationFailed || l.now.Sub(start) > 4*time.Second {
			l.t.Fatal(local, "no answer from the server")
		}
		l.step()
	}
	if err := l.c.commitLocalMigration(0, candidate, l.now); err != nil {
		l.t.Fatal(local, err)
	}
	delete(l.open, old)
	return l.now.Sub(start)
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
						if took := l.move(last); took > 6*delay+20*time.Millisecond {
							t.Fatalf("move %d took %s", n, took)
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
			if fmt.Sprint(others) != fmt.Sprint([]uint64{0x1a, 0x01}) {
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
			if fmt.Sprint(others) != fmt.Sprint([]uint64{0x01}) {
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

// The server's answer repeats the RETIREs the client hasn't acknowledged, but
// only where the client has moved to, and only in a full-size packet.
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
			retires := 0
			for _, f := range probeFrames(t, c, raw, now) {
				if f.Type() == 0x19 {
					retires++
				}
			}
			if want := map[string]int{"moved": 1}[mode]; retires != want {
				t.Fatal("answer retires", retires, "IDs, want", want)
			}
		})
	}
}
