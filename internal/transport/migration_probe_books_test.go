package transport

import (
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// probing is a connection whose client is to probe next, its challenge not yet
// sent: to migrate there, or, staged, while the path carries on.
type probing struct {
	client, server    *Conn
	app               *pathApplication
	old, next, remote netip.AddrPort
	now               time.Time
}

func newProbing(t *testing.T, staged bool) *probing {
	t.Helper()
	p := &probing{old: netip.MustParseAddrPort("192.0.2.1:443"), next: netip.MustParseAddrPort("198.51.100.1:445"), remote: netip.MustParseAddrPort("192.0.2.2:444"), now: time.Unix(101, 0)}
	p.client, p.server = testPair(t, wire.Version1, streamParameters())
	drivePair(t, p.client, p.server, false, false)
	if err := p.client.activateBasePath(p.old, p.remote); err != nil {
		t.Fatal(err)
	}
	if err := p.server.activateBasePath(p.remote, p.old); err != nil {
		t.Fatal(err)
	}
	p.server.publishRemoteAddress(p.old)
	p.client.peerParams.DisableActiveMigration = false
	p.server.config.allowCandidateMigration, p.server.config.allowFreshCIDMigration, p.server.config.allowIPMigration = true, true, true
	p.app = p.client.multipath.paths[0].application
	prepare := p.client.prepareLocalMigration
	if staged {
		prepare = p.client.prepareLocalPathProbe
	}
	if _, err := prepare(0, p.next, p.now); err != nil {
		t.Fatal(err)
	}
	return p
}

// exchange has each side send what it has, delay after the last, and returns
// how many of the client's packets went to next. deliver decides which
// arrive, given the client's address they use.
func (p *probing) exchange(t *testing.T, delay time.Duration, deliver func(client netip.AddrPort) bool) (probes int) {
	t.Helper()
	for side, sender := range []*Conn{p.client, p.server} {
		type packet struct {
			raw   []byte
			tuple pathTuple
		}
		var packets []packet
		for range 16 {
			_, tuple, raw, err := sender.nextBoundMultipathPacket(p.now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
			packets = append(packets, packet{append([]byte(nil), raw...), tuple})
		}
		p.now = p.now.Add(delay)
		for _, packet := range packets {
			receiver, address := p.server, packet.tuple.local
			if side == 1 {
				receiver, address = p.client, packet.tuple.remote
			} else if address == p.next {
				probes++
			}
			if !deliver(address) {
				continue
			}
			if err := receiver.handleBoundMultipathPacket(packet.raw, packet.tuple.remote, packet.tuple.local, p.now); err != nil {
				t.Fatal(err)
			}
		}
	}
	return probes
}

// A probe goes to an address the path doesn't use, so a full window on the
// path, whose own network may just have died, doesn't hold it back.
func TestMigrationProbeIgnoresFullWindow(t *testing.T) {
	p := newProbing(t, false)
	p.app.sent.BytesInFlight = p.app.congestion.Window()
	raw, tuple, err := p.client.nextLocalMigrationProbe(0, p.now)
	if err != nil || raw == nil || tuple.local != p.next {
		t.Fatal("probe held back by the path's full window", raw != nil, err)
	}
}

// Losing a probe says nothing about the path in use (RFC 9000 §9.4).
func TestLostMigrationProbeIsNotPathLoss(t *testing.T) {
	p := newProbing(t, true)
	id, err := p.client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	window, sent, probes := p.app.congestion.Window(), p.app.space.nextPN, 0
	for range 8 {
		if _, err := p.client.WriteStream(id, []byte("on the path"), false); err != nil {
			t.Fatal(err)
		}
		probes += p.exchange(t, 20*time.Millisecond, func(client netip.AddrPort) bool { return client == p.old })
	}
	if largest, _ := p.app.sent.LargestAcked(recovery.Application); probes == 0 || largest < sent+4 {
		t.Fatal("no probe lost, or too little acknowledged after it", probes, largest)
	}
	if p.app.sent.LostBytes() != 0 || p.app.congestion.Window() < window {
		t.Fatal("lost probe taken for the path's loss: lost", p.app.sent.LostBytes(), "window", window, "->", p.app.congestion.Window())
	}
}

// Nor does a probe's round trip, over another network, measure the path's.
func TestMigrationProbeIsNotPathRTT(t *testing.T) {
	p := newProbing(t, true)
	before, probes := p.app.sent.RTT, 0
	for range 4 {
		probes += p.exchange(t, 300*time.Millisecond, func(netip.AddrPort) bool { return true })
	}
	if probes == 0 {
		t.Fatal("no probe sent")
	}
	if p.app.sent.RTT != before {
		t.Fatal("probe's round trip changed the path's RTT", before.Smoothed, "->", p.app.sent.RTT.Smoothed)
	}
}

// An unanswered probe of another address doesn't put off the path's
// keepalive: no PTO follows it, so the path would stay silent and time out.
func TestUnansweredProbeKeepsKeepAlive(t *testing.T) {
	p := newProbing(t, true)
	p.client.config.KeepAlivePeriod = time.Second
	before := p.client.keepAliveDeadline()
	if raw, _, err := p.client.nextLocalMigrationProbe(0, p.now); err != nil || raw == nil {
		t.Fatal(raw != nil, err)
	}
	if got := p.client.keepAliveDeadline(); before.IsZero() || got != before {
		t.Fatal("keepalive deadline", before, "->", got)
	}
}

// Answers to another address go out past a full window, but only so many at
// once and per round trip, and the owner wakes for the next.
func TestOffPathResponsesArePaced(t *testing.T) {
	p := newProbing(t, true)
	if err := p.app.sent.OnSent(recovery.Application, recovery.Packet{Number: p.app.space.nextPN, SentAt: p.now, Bytes: 1200, AckEliciting: true, InFlight: true}); err != nil {
		t.Fatal(err)
	}
	p.app.space.nextPN++
	p.app.sent.BytesInFlight = p.app.congestion.Window()
	p.app.sent.RTT.Smoothed = 100 * time.Millisecond
	candidate := p.app.localMigrations[0]
	// The candidate's own challenge goes first: it isn't part of the limit.
	if raw, _, err := p.client.sealMigrationProbe(0, candidate, p.now, true); err != nil || raw == nil {
		t.Fatal("challenge", err)
	}
	answers := func(now time.Time) (n int) {
		t.Helper()
		for range 100 {
			if candidate.responsePending == nil {
				if err := candidate.queueResponse(wire.PathResponseFrame{Data: [8]byte{1}}); err != nil {
					t.Fatal(err)
				}
			}
			raw, _, err := p.client.sealMigrationProbe(0, candidate, now, true)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				return n
			}
			if candidate.responsePending == nil { // else its own retry
				n++
			}
		}
		return n
	}
	if n := answers(p.now); n != probePaceBurst {
		t.Fatal("answers at once", n)
	}
	if want := p.now.Add(10 * time.Millisecond); candidate.pacingAt != want || p.client.multipathPathsDeadline() != want {
		t.Fatal("next answer at", candidate.pacingAt, "timer", p.client.multipathPathsDeadline(), "want", want)
	}
	if n := answers(p.now.Add(10 * time.Millisecond)); n != 1 {
		t.Fatal("answers a tenth of a round trip later", n)
	}
	if n := answers(p.now.Add(time.Second)); n != probePaceBurst {
		t.Fatal("answers after a pause", n)
	}
}

// A probe that is the first ack-eliciting packet since the last receive
// restarts the idle timeout (RFC 9000 §10.1), once, or the connection could
// end while the answer is on its way. The keepalive stays due.
func TestProbeRestartsIdleTimeout(t *testing.T) {
	p := newProbing(t, true)
	p.client.config.Parameters.MaxIdleTimeout, p.client.config.KeepAlivePeriod = 30_000, time.Second
	keepAlive, last := p.client.keepAliveDeadline(), p.client.idle.last
	idle := p.client.IdleDeadline().Sub(last)
	for i, at := range []time.Time{p.now.Add(500 * time.Millisecond), p.now.Add(time.Second)} {
		candidate := p.app.localMigrations[0]
		candidate.validation.next = time.Time{}
		if raw, _, err := p.client.sealMigrationProbe(0, candidate, at, true); err != nil || raw == nil {
			t.Fatal(i, raw != nil, err)
		}
		if got, want := p.client.IdleDeadline(), p.now.Add(500*time.Millisecond).Add(idle); got != want {
			t.Fatal("probe", i, "idle deadline", got, "want", want)
		}
		if got := p.client.keepAliveDeadline(); got != keepAlive {
			t.Fatal("probe", i, "moved the keepalive", keepAlive, "->", got)
		}
	}
	// Nor does an ordinary packet after it, until something is received.
	at := p.now.Add(2 * time.Second)
	want := p.client.IdleDeadline()
	p.client.sentIdleActivity(at, true)
	if got := p.client.IdleDeadline(); got != want || !p.client.keepAliveDeadline().IsZero() {
		t.Fatal("ordinary packet after a probe", want, "->", got, p.client.keepAliveDeadline())
	}
	p.client.receivedIdleActivity(at)
	if got := p.client.IdleDeadline(); got != at.Add(idle) {
		t.Fatal("receive didn't restart", got)
	}
	// A probe at the very time of the receive is still the first.
	p.client.probedIdleActivity(at)
	p.client.probedIdleActivity(at.Add(time.Second))
	if got := p.client.IdleDeadline(); got != at.Add(idle) {
		t.Fatal("a second probe restarted it", got)
	}
}

// A peer that keeps moving makes a new candidate each time, whose first
// challenge is due at once: the limit is the path's, not the candidate's.
func TestPeerMovesPaceChallenges(t *testing.T) {
	f := newProvisionalFixture(t)
	f.send(f.old, wire.PingFrame{})
	f.a.sent.RTT.Smoothed = time.Hour
	challenges := 0
	for i := range 3 * probePaceBurst {
		f.send(netip.AddrPortFrom(f.newer.Addr(), uint16(1000+i)), wire.PingFrame{})
		for range 4 {
			raw, tuple, err := f.server.nextMigrationProbe(1, f.now)
			if err != nil {
				t.Fatal(err)
			}
			if raw != nil && tuple.remote != f.old {
				challenges++
			}
		}
	}
	if challenges != probePaceBurst {
		t.Fatal("challenges", challenges)
	}
	if at := f.server.multipathPathsDeadline(); !at.After(f.now) {
		t.Fatal("a held challenge leaves the timer in the past", at, f.now)
	}
	if held := f.a.migration.candidate; !held.pacingAt.After(f.now) {
		t.Fatal("no timer for the held challenge", held.pacingAt)
	}
}

// An answer waiting for its turn doesn't hold the candidate's own challenge,
// nor leave that challenge's retry time to fire again and again.
func TestPacedAnswerLetsRetryGo(t *testing.T) {
	for _, local := range []bool{true, false} {
		p := newProbing(t, true)
		p.app.sent.RTT.Smoothed = time.Hour
		candidate := p.app.localMigrations[0]
		if !local {
			// As the peer's: held by the same limit, but quietly.
			p.app.localMigrations = nil
			p.app.migration = &migrationSelection{candidate: candidate}
		}
		for range probePaceBurst {
			p.app.peerProbes.sent(p.now, time.Hour)
		}
		if err := candidate.queueResponse(wire.PathResponseFrame{Data: [8]byte{1}}); err != nil {
			t.Fatal(err)
		}
		sent := 0
		for range 4 {
			raw, _, err := p.client.sealMigrationProbe(0, candidate, p.now, local)
			if err != nil {
				t.Fatal(err)
			}
			if raw != nil {
				sent++
			}
		}
		if want := map[bool]int{true: 1, false: 0}[local]; sent != want || candidate.responsePending == nil {
			t.Fatal("local", local, "sent", sent, "want", want)
		}
		if at := p.client.multipathPathsDeadline(); !at.After(p.now) {
			t.Fatal("local", local, "timer in the past", at, p.now)
		}
	}
}

// A peer's address already proven, but not yet moved to, still gets its
// answer when the limit allows: the owner has a timer for it.
func TestPacedAnswerOnProvenAddressWakes(t *testing.T) {
	p := newProbing(t, true)
	p.app.sent.RTT.Smoothed = time.Hour
	candidate := p.app.localMigrations[0]
	p.app.localMigrations = nil
	p.app.migration = &migrationSelection{candidate: candidate}
	candidate.validation = pathValidation{state: PathValidated}
	for range probePaceBurst {
		p.app.peerProbes.sent(p.now, time.Hour)
	}
	if err := candidate.queueResponse(wire.PathResponseFrame{Data: [8]byte{1}}); err != nil {
		t.Fatal(err)
	}
	if raw, _, err := p.client.sealMigrationProbe(0, candidate, p.now, false); err != nil || raw != nil {
		t.Fatal("not held", err)
	}
	if at := p.client.multipathPathsDeadline(); at != p.now.Add(6*time.Minute) {
		t.Fatal("timer", at, "want in a tenth of the round trip")
	}
}

// An answer the address has no credit for doesn't leave a due challenge's
// retry time in the past, which would run the owner without end.
func TestCreditBlockedAnswerLeavesNoPastTimer(t *testing.T) {
	p := newProbing(t, true)
	candidate := p.app.localMigrations[0]
	if raw, _, err := p.client.sealMigrationProbe(0, candidate, p.now, true); err != nil || raw == nil {
		t.Fatal("challenge", err)
	}
	if err := candidate.queueResponse(wire.PathResponseFrame{Data: [8]byte{1}}); err != nil {
		t.Fatal(err)
	}
	candidate.budget = Amplification{}
	due := candidate.validation.next
	if raw, _, err := p.client.sealMigrationProbe(0, candidate, due, true); err != nil || raw != nil {
		t.Fatal("sent without credit", err)
	}
	if at := p.client.multipathPathsDeadline(); !at.After(due) {
		t.Fatal("timer in the past", at, due)
	}
}
