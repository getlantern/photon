package transport

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

var probeNext = netip.MustParseAddrPort("192.0.2.10:5000")

// startMove has the client start a Migrate to probeNext, and returns its probe.
func startMove(t *testing.T, l *rapidLink) (*migrationCandidate, []byte) {
	t.Helper()
	candidate, err := l.c.prepareLocalMigration(0, probeNext, l.now)
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := l.c.nextLocalMigrationProbe(0, l.now)
	if err != nil || raw == nil {
		t.Fatal("no probe", err)
	}
	return candidate, raw
}

// toClientOn has the client receive frames as the server's packet pn on its
// socket local.
func (l *rapidLink) toClientOn(local netip.AddrPort, pn uint64, marking ECN, frames ...wire.Frame) {
	l.t.Helper()
	var payload []byte
	for _, f := range frames {
		var err error
		if payload, err = f.Append(payload); err != nil {
			l.t.Fatal(err)
		}
	}
	raw := sealPathPayload(l.t, l.s.writeKeys(applicationSpace), l.s.peerCID, 0, pn, payload)
	if err := l.c.handleBoundMultipathPacketECN(raw, local, probeServer, l.now, marking); err != nil {
		l.t.Fatal(err)
	}
}

// A probe's ACK lets the peer update its keys again, as any other ACK does
// (RFC 9001 §6.2), so it must count as one.
func TestProbeACKConfirmsKeyPhase(t *testing.T) {
	l := newRapidLink(t, wire.Version1, time.Millisecond)
	if err := l.s.InitiateKeyUpdateAt(l.now); err != nil {
		t.Fatal(err)
	}
	raw, err := l.s.nextPacketOnPath(0, l.now)
	if err != nil || raw == nil {
		t.Fatal("no packet in the new phase", err)
	}
	if err := l.c.handleBoundMultipathPacket(raw, probeClient, probeServer, l.now); err != nil {
		t.Fatal(err)
	}
	if !l.c.applicationKeys.updated || l.c.applicationKeys.ackSent {
		t.Fatal("the client didn't follow the update, or acknowledged it already")
	}
	startMove(t, l)
	if !l.c.applicationKeys.ackSent {
		t.Fatal("the probe's ACK doesn't count")
	}
}

// Each RETIRE of an ID a Migrate offers has it offer another at once. They
// are paced, or the peer could have full-size packets sent as fast as it asks.
func TestOffersOfIDsPaced(t *testing.T) {
	l := newRapidLink(t, wire.Version1, time.Millisecond)
	candidate, _ := startMove(t, l)
	local := l.c.multipath.path(0).local
	offers := 0
	for n := range uint64(3 * probePaceBurst) {
		ids, _ := newIDs(t, 0, local.unusedByPeer(0, true))
		ids = slices.DeleteFunc(ids, func(seq uint64) bool { return !local.sent[seq] })
		if len(ids) == 0 {
			break // it can retire only what it was sent
		}
		l.toClientOn(probeClient, 1000+n, ECNUnknown, wire.RetireConnectionIDFrame{Sequence: ids[0]})
		raw, _, err := l.c.nextLocalMigrationProbe(0, l.now)
		if err != nil {
			t.Fatal(err)
		}
		if raw != nil {
			offers++
		}
	}
	if offers != probePaceBurst {
		t.Fatal(offers, "offers at once, want", probePaceBurst)
	}
	if !candidate.offerIDs || !candidate.pacingAt.After(l.now) {
		t.Fatal("the last offer was dropped, not delayed")
	}
	if raw, _, err := l.c.nextLocalMigrationProbe(0, candidate.pacingAt); err != nil || raw == nil {
		t.Fatal("no offer once its turn came", err)
	}
}

// While another socket has yet to learn to route a new ID, a probe leaves it
// out: the peer could use it there.
func TestProbeWaitsForIDPublication(t *testing.T) {
	for _, renewed := range []bool{false, true} {
		t.Run(fmt.Sprintf("renewed=%v", renewed), func(t *testing.T) {
			l := newRapidLink(t, wire.Version1, time.Millisecond)
			local := l.c.multipath.path(0).local
			candidate, _ := startMove(t, l)
			if renewed {
				// The probe goes unanswered: it renews the IDs.
				l.c.forwardsCIDs = true
				l.now = candidate.validation.next
			} else {
				ids, _ := newIDs(t, 0, local.unusedByPeer(0, true))
				l.toClientOn(probeClient, 1000, ECNUnknown, wire.RetireConnectionIDFrame{Sequence: ids[0]})
				l.c.forwardingBlocked = true
				if raw, _, err := l.c.nextLocalMigrationProbe(0, l.now); err != nil || raw != nil {
					t.Fatal("offered an unpublished ID", err)
				}
				l.now = candidate.validation.next
				l.c.multipath.peerLimit = 0 // no renewal
			}
			raw, _, err := l.c.nextLocalMigrationProbe(0, l.now)
			if err != nil || raw == nil {
				t.Fatal("no probe", err)
			}
			ids, _ := newIDs(t, 0, probeFrames(t, l.s, raw, l.now))
			for _, seq := range ids {
				if seq == local.highest || renewed {
					t.Fatal("the probe issues unpublished ID", seq)
				}
			}
			if !renewed && len(ids) == 0 {
				t.Fatal("leaves out the published IDs too")
			}
			if local.sent[local.highest] || !l.c.forwardingBlocked {
				t.Fatal("an unpublished ID counts as sent, or may be")
			}
			// Installed: they go at once, not with the next challenge.
			l.c.forwardingBlocked = false
			raw, _, err = l.c.nextLocalMigrationProbe(0, l.now)
			if err != nil || raw == nil {
				t.Fatal("the ID isn't offered once published", err)
			}
			if ids, _ := newIDs(t, 0, probeFrames(t, l.s, raw, l.now)); len(ids) == 0 || ids[len(ids)-1] != local.highest {
				t.Fatal("offers", ids, "want", local.highest)
			}
		})
	}
}

// A server sends only probing frames from its preferred address until it has
// validated the client there, even if the client already uses it (RFC 9000
// §9.6.2).
func TestPreferredAddressProbesOnlyBeforeValidation(t *testing.T) {
	client, server, address := preferredAddressPair(t, wire.Version1)
	local := netip.MustParseAddrPort("127.0.0.1:4000")
	original := netip.MustParseAddrPort("127.0.0.1:443")
	preferred := netip.AddrPortFrom(netip.AddrFrom4(address.IPv4), address.IPv4Port)
	if err := client.activateBasePath(local, original); err != nil {
		t.Fatal(err)
	}
	if err := server.activateBasePath(original, local); err != nil {
		t.Fatal(err)
	}
	server.config.allowCandidateMigration, server.config.allowFreshCIDMigration = true, true
	now := time.Unix(101, 0)
	if _, err := client.preparePreferredMigration(local, preferred, now); err != nil {
		t.Fatal(err)
	}
	raw, _, err := client.nextLocalMigrationProbe(0, now)
	if err != nil || raw == nil {
		t.Fatal(err)
	}
	if err := server.handleBoundMultipathPacket(raw, preferred, local, now); err != nil {
		t.Fatal(err)
	}
	app := server.multipath.path(0).application
	nomination := makePeerPacket(t, client, applicationSpace, 1000, wire.PingFrame{})
	if err := server.handleBoundMultipathPacket(nomination, preferred, local, now); err != nil {
		t.Fatal(err)
	}
	if !app.migration.candidateNominated || app.migration.candidate.validation.state == PathValidated {
		t.Fatal("want a nomination before validation")
	}
	retire := &sendItem{frame: wire.RetireConnectionIDFrame{Sequence: 0}, queued: true, bytes: 32}
	app.space.appendQueue(retire)
	server.countRetire(retire)
	server.queuedBytes += retire.bytes
	sent := 0
	for range 100 {
		raw, tuple, err := server.nextMigrationProbe(0, now)
		if err != nil {
			t.Fatal(err)
		}
		if raw != nil && tuple.local == preferred {
			sent++
			for _, f := range probeFrames(t, client, raw, now) {
				if !wire.ProbingFrame(f) {
					t.Fatalf("frame %#x from the preferred address", f.Type())
				}
			}
		}
		now = now.Add(10 * time.Millisecond)
	}
	if sent == 0 {
		t.Fatal("no probe")
	}
}

// With a large connection ID limit, more RETIREs can wait than fit a packet.
func TestProbeRepeatsOnlyWhatFits(t *testing.T) {
	l := newRapidLink(t, wire.Version1, time.Millisecond)
	_, raw := startMove(t, l)
	if err := l.s.handleBoundMultipathPacket(raw, probeServer, probeNext, l.now); err != nil {
		t.Fatal(err)
	}
	const waiting = 900
	app := l.s.multipath.path(0).application
	for seq := range uint64(waiting) {
		item := &sendItem{frame: wire.RetireConnectionIDFrame{Sequence: seq}, queued: true, bytes: 32}
		app.space.appendQueue(item)
		l.s.countRetire(item)
		l.s.queuedBytes += item.bytes
	}
	raw, tuple, err := l.s.nextMigrationProbe(0, l.now)
	if err != nil || len(raw) != minimumQUICMTU || tuple.remote != probeNext {
		t.Fatal("no answer", len(raw), err)
	}
	retires := 0
	for _, f := range probeFrames(t, l.c, raw, l.now) {
		if f.Type() == 0x19 {
			retires++
		}
	}
	if noted := len(app.retireRepeats[0].items); retires == 0 || retires == waiting || noted != retires {
		t.Fatal("carries", retires, "RETIREs of", waiting, "and notes", noted)
	}
}

// Those RETIREs leave room for the ACK owed, which the peer may need before it
// can retire more itself.
func TestProbeACKGoesBeforeRepeats(t *testing.T) {
	l := newRapidLink(t, wire.Version1, time.Millisecond)
	l.toClientOn(probeClient, 1000, ECNUnknown, wire.PingFrame{})
	app := l.c.multipath.path(0).application
	for seq := range uint64(900) {
		item := &sendItem{frame: wire.RetireConnectionIDFrame{Sequence: seq}, queued: true, bytes: 32}
		app.space.appendQueue(item)
		l.c.countRetire(item)
		l.c.queuedBytes += item.bytes
	}
	_, raw := startMove(t, l)
	acks, retires := 0, 0
	for _, f := range probeFrames(t, l.s, raw, l.now) {
		switch f.Type() {
		case 0x02, 0x03:
			acks++
		case 0x19:
			retires++
		}
	}
	if acks != 1 || retires == 0 {
		t.Fatal("carries", acks, "ACKs and", retires, "RETIREs")
	}
}

// The largest active_connection_id_limit a peer accepts doesn't overflow the
// bound on RETIREs into one that any RETIRE exceeds.
func TestRetireBoundWithLargestIDLimit(t *testing.T) {
	c, _ := testPair(t, wire.Version1, streamParameters())
	for _, limit := range []uint64{1 << 61, wire.MaxVarint} {
		c.config.Parameters.ActiveConnectionIDLimit = limit
		for _, frameType := range []uint64{0, 0x18} {
			if err := c.checkRetirements(0, 1, frameType); err != nil {
				t.Fatal(limit, frameType, err)
			}
		}
	}
}

// The history of packets whose ID frames were applied on a probed socket is
// bounded. A packet older than it reaches may not have been applied, so it
// isn't acknowledged there, and is applied if it arrives where it belongs.
func TestForgottenControlPacketNotAcknowledged(t *testing.T) {
	l := newRapidLink(t, wire.Version1, time.Millisecond)
	startMove(t, l)
	app, local := l.c.multipath.path(0).application, l.c.multipath.path(0).local
	app.candidateCIDControls, _ = NewReceived(64)
	for n := range uint64(65) {
		if _, err := app.candidateCIDControls.Record(2000+2*n, l.now); err != nil {
			t.Fatal(err)
		}
	}
	ids, _ := newIDs(t, 0, local.unusedByPeer(0, true))
	for i, socket := range []netip.AddrPort{probeNext, probeClient} {
		l.toClientOn(socket, 1999, ECNUnknown, wire.RetireConnectionIDFrame{Sequence: ids[0]})
		_, active := local.active[ids[0]]
		acknowledged := receivedPacketNumber(app.space.received, 1999)
		if want := i == 1; acknowledged != want || active == want {
			t.Fatal(socket, "applied:", !active, "acknowledged:", acknowledged, "want both", want)
		}
	}
}

// An acknowledged packet's ECN marking is counted (RFC 9000 §13.4.1), or the
// peer takes the path for one that clears it.
func TestProbedSocketCountsECN(t *testing.T) {
	l := newRapidLink(t, wire.Version1, time.Millisecond)
	startMove(t, l)
	received := l.c.multipath.path(0).application.space.received
	ids, _ := newIDs(t, 0, l.c.multipath.path(0).local.unusedByPeer(0, true))
	for i, marking := range []ECN{ECNECT0, ECNCE} {
		before := received.ecn
		l.toClientOn(probeNext, 1000+uint64(i), marking, wire.RetireConnectionIDFrame{Sequence: ids[i]})
		before[map[ECN]int{ECNECT0: 0, ECNCE: 2}[marking]]++
		if received.ecn != before {
			t.Fatal("counts", received.ecn, "want", before)
		}
	}
}

// Renewal takes effect only if it leaves the peer an ID to answer a move
// with, besides the one it uses.
func TestRenewKeepsIDsWhenFewAreLeft(t *testing.T) {
	for left := range 4 {
		l := newLocalIDs([]byte{1, 2, 3, 4})
		if _, err := l.issue(4); err != nil {
			t.Fatal(err)
		}
		for n := 0; l.remainingLifetime() > left; n++ {
			l.ids.remember(fmt.Appendf(nil, "spent %d", n))
		}
		// An application's generator, which can't take an ID back.
		generated := 0
		l.generate = func() ([]byte, error) {
			generated++
			return []byte{9, 9, 9, byte(generated)}, nil
		}
		frames, err := l.renew(4)
		if err != nil {
			t.Fatal(err)
		}
		if left < 2 {
			if len(frames) != 0 || l.retireBefore != 0 || l.highest != 3 || len(l.active) != 4 || l.current() != 4 {
				t.Fatal(left, "left: renewed with", len(frames), "IDs, retiring before", l.retireBefore, "active", len(l.active), "highest", l.highest)
			}
			if l.remainingLifetime() != left || generated != 0 {
				t.Fatal(left, "left: spent", left-l.remainingLifetime(), "and generated", generated)
			}
		} else if len(frames) != left || l.retireBefore != 4 {
			t.Fatal(left, "left: issued", len(frames), "retiring before", l.retireBefore)
		}
	}
}

// The same for IDs from a stream, whose last values are all usable though
// the handshake's ID, already passed, counts against them.
func TestRenewSpendsNoStreamIDsInVain(t *testing.T) {
	for left := range uint64(4) {
		stream, err := newCIDStream(2, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.key(); err != nil {
			t.Fatal(err)
		}
		l := newLocalIDs(stream.permute(0))
		l.ids.stream = stream
		stream.next = 1
		if _, err := l.issue(4); err != nil {
			t.Fatal(err)
		}
		stream.next = 1<<16 - left
		frames, err := l.renew(4)
		if err != nil {
			t.Fatal(err)
		}
		if left >= 2 {
			if uint64(len(frames)) != left || stream.remaining() != 0 {
				t.Fatal(left, "left: issued", len(frames), "with", stream.remaining(), "over")
			}
			continue
		}
		if len(frames) != 0 || uint64(stream.remaining()) != left {
			t.Fatal(left, "left: issued", len(frames), "with", stream.remaining(), "over")
		}
		// What is left still replaces an ID the peer retires.
		l.markSent(1)
		if _, err := l.retire(1, nil); err != nil {
			t.Fatal(err)
		}
		if frames, err := l.issue(4); err != nil || uint64(len(frames)) != left {
			t.Fatal(left, "left: replaced", len(frames), err)
		}
	}
}

// When the last network fails, a path's context ends with the connection's
// own error, not as an abandoned path.
func TestPathContextLastNetworkFails(t *testing.T) {
	down := errors.New("network down")
	c, _ := sendingPathPair(t, wire.Version1)
	for id := range uint64(2) {
		if err := c.bindPreparedPath(id, netip.AddrPortFrom(probeClient.Addr(), 443+uint16(id)), probeServer); err != nil {
			t.Fatal(err)
		}
	}
	e, err := NewClientOnlyEndpoint(8, 8)
	if err != nil {
		t.Fatal(err)
	}
	connection, closeConnection := context.WithCancelCause(context.Background())
	ctx, ok := c.PathContext(connection, 1)
	if !ok {
		t.Fatal("no context")
	}
	e.failPaths(c, []uint64{0, 1}, down)
	if ctx.Err() != nil {
		t.Fatal("the path ended before the connection")
	}
	if !errors.Is(c.check(), down) {
		t.Fatal("the connection didn't fail with its network", c.check())
	}
	closeConnection(c.check())
	var abandoned *PathAbandonedError
	if cause := context.Cause(ctx); !errors.Is(cause, down) || errors.As(cause, &abandoned) {
		t.Fatal("cause", cause)
	}
}
