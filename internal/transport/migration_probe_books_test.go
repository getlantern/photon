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
			n++
		}
		return n
	}
	if n := answers(p.now); n != responsePaceBurst {
		t.Fatal("answers at once", n)
	}
	if want := p.now.Add(10 * time.Millisecond); candidate.pacingAt != want || p.client.multipathPathsDeadline() != want {
		t.Fatal("next answer at", candidate.pacingAt, "timer", p.client.multipathPathsDeadline(), "want", want)
	}
	if n := answers(p.now.Add(10 * time.Millisecond)); n != 1 {
		t.Fatal("answers a tenth of a round trip later", n)
	}
	if n := answers(p.now.Add(time.Second)); n != responsePaceBurst {
		t.Fatal("answers after a pause", n)
	}
	// A challenge of the client's own isn't held by them.
	candidate.responsePending = nil
	if raw, _, err := p.client.sealMigrationProbe(0, candidate, p.now.Add(time.Second), true); err != nil || raw == nil {
		t.Fatal("own challenge held by the answers' limit", err)
	}
}
