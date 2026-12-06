package transport

import (
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// TestRetirePriorToLeavingOnlyReservedIDs: a NEW_CONNECTION_ID repeating a
// reserved sequence with a raised RetirePriorTo leaves only reserved IDs. One
// never sent takes over the established tuple; if every one was sent to
// another address, the connection closes as having no viable path instead of
// failing to route the RETIREs.
func TestRetirePriorToLeavingOnlyReservedIDs(t *testing.T) {
	for _, sent := range []bool{false, true} {
		t.Run(map[bool]string{false: "unsent", true: "sent"}[sent], func(t *testing.T) {
			c, s := probePair(t, wire.Version1)
			now := time.Unix(101, 0)
			app := s.multipath.paths[0].application
			var err error
			if app.migration, err = newMigrationSelection(*app.network); err != nil {
				t.Fatal(err)
			}
			peers := s.multipath.path(0).peer
			var top uint64
			for seq := range peers.active {
				top = max(top, seq)
			}
			var holder *migrationCandidate
			for i := 0; ; i++ {
				r, err := app.migration.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), uint16(500+i))}, true, true, 1200, now, time.Second)
				if err != nil || r == nil {
					t.Fatal("responder", err)
				}
				seq, ok := peers.reserveMigrationID(r)
				if !ok {
					app.migration.responders = app.migration.responders[:len(app.migration.responders)-1]
					break
				}
				r.peerSequence, r.hasPeerSequence = seq, true
				if sent && !peers.sentMigrationID(r, seq) {
					t.Fatal("setup: mark sent")
				}
				if seq == top {
					holder = r
				}
			}
			if holder == nil {
				t.Fatal("setup: top sequence not reserved", top)
			}
			id := peers.active[top]
			raw := makePeerPacket(t, c, applicationSpace, 7000, wire.NewConnectionIDFrame{Sequence: top, RetirePriorTo: top, ConnectionID: id.cid, StatelessResetToken: id.token})
			err = s.handleBoundMultipathPacket(raw, probeServer, probeClient, now)
			if sent {
				var te *TransportError
				if !errors.As(err, &te) || te.Code != 0x10 || te.Reason != "no connection ID left for the established path" {
					t.Fatal("want NO_VIABLE_PATH for no CID left, got", err)
				}
				return
			}
			if err != nil {
				t.Fatal("closed with an unsent reservation left", err)
			}
			if peers.current != top || peers.active[top].reservation != nil {
				t.Fatal("unsent reservation not taken for the established tuple", peers.current, top)
			}
			if !peers.migrationRevoked(holder) {
				t.Fatal("holder kept a reservation it lost")
			}
			if string(s.peerCID) != string(id.cid) {
				t.Fatal("established tuple not sending on the reclaimed CID")
			}
		})
	}
}

// TestEvictionWaitsForLastResponse: under CID pressure, a responder that just
// answered keeps its CID until the packet carrying that response is
// acknowledged, or a migration PTO has passed (the response crossed a tuple
// with no RTT estimate). That keeps the RETIRE freeing the CID behind any
// response faster than the wait; a slower one can still be overtaken. A loss
// verdict from later packets on the established tuple doesn't count, but a
// late ACK of the response does. The waiting candidate is woken at that PTO.
func TestEvictionWaitsForLastResponse(t *testing.T) {
	for _, mode := range []string{"timeout", "acked", "lost-then-acked"} {
		t.Run(mode, func(t *testing.T) {
			c, s := probePair(t, wire.Version1)
			now := time.Unix(101, 0)
			app := s.multipath.paths[0].application
			var err error
			if app.migration, err = newMigrationSelection(*app.network); err != nil {
				t.Fatal(err)
			}
			m := app.migration
			peers := s.multipath.path(0).peer
			holder, err := m.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 500)}, true, true, 3600, now, time.Second)
			if err != nil || holder == nil {
				t.Fatal(err)
			}
			// Two responses, so the last one's packet number isn't zero.
			for _, b := range []byte{1, 3} {
				if err := holder.queueResponse(wire.PathResponseFrame{Data: [8]byte{b}}); err != nil {
					t.Fatal(err)
				}
			}
			for other, id := range peers.active {
				if other != peers.current && other != 1 {
					id.used = true
					peers.setActive(other, id)
				}
			}
			for range 2 {
				if raw, _, err := s.nextMigrationProbe(0, now); err != nil || raw == nil {
					t.Fatal("setup: holder didn't answer", raw != nil, err)
				}
			}
			if holder.responsePending != nil || holder.respondedAt != now || holder.respondedPN != app.space.nextPN-1 || holder.respondedPN == 0 {
				t.Fatal("setup: last response not stamped", holder.respondedPN, app.space.nextPN)
			}
			owing, err := m.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 501)}, true, true, 3600, now, time.Second)
			if err != nil || owing == nil {
				t.Fatal(err)
			}
			if err := owing.queueResponse(wire.PathResponseFrame{Data: [8]byte{2}}); err != nil {
				t.Fatal(err)
			}
			pto := s.migrationPTO(app)
			// Longer than the established path's RTT, but the response's tuple
			// is unmeasured.
			soon := now.Add(max(app.sent.RTT.Smoothed, 50*time.Millisecond))
			if raw, _, err := s.nextMigrationProbe(0, soon); err != nil || raw != nil {
				t.Fatal("sent without a free CID", raw != nil, err)
			}
			if !app.ownsProbeResponder(holder) {
				t.Fatal("evicted a responder whose response may still be in flight")
			}
			if want := now.Add(pto); !owing.pacingAt.Equal(want) {
				t.Fatal("waiting candidate not woken when it may evict", owing.pacingAt, want)
			}
			if deadline := s.multipathPathsDeadline(); deadline.IsZero() || deadline.After(now.Add(pto)) {
				t.Fatal("connection timer misses the eviction", deadline)
			}
			at := now.Add(pto)
			pn := holder.respondedPN
			peerPN := uint64(7100)
			ack := func(ranges ...wire.AckRange) {
				t.Helper()
				peerPN++
				raw := makePeerPacket(t, c, applicationSpace, peerPN, wire.AckFrame{Ranges: ranges})
				if err := s.handleBoundMultipathPacket(raw, probeServer, probeClient, soon); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "lost-then-acked" {
				// Three later packets on the established tuple, acknowledged
				// first, get the response declared lost while it may still be
				// in flight on its slower tuple.
				for range 3 {
					if err := app.recordSent(recovery.Packet{Number: app.space.nextPN, SentAt: now, Bytes: 100, AckEliciting: true, InFlight: true}); err != nil {
						t.Fatal(err)
					}
				}
				ack(wire.AckRange{Smallest: pn + 1, Largest: pn + 3})
				if n := app.sent.Outstanding(recovery.Application); n != 0 {
					t.Fatal("setup: response not declared lost", n)
				}
				if _, _, err := s.nextMigrationProbe(0, soon); err != nil {
					t.Fatal(err)
				}
				if !app.ownsProbeResponder(holder) || holder.responseLanded {
					t.Fatal("a loss verdict from the established tuple evicted the responder")
				}
			}
			if mode != "timeout" {
				ack(wire.AckRange{Smallest: pn, Largest: pn})
				if !holder.responseLanded {
					t.Fatal("ACK of the response's packet not noted")
				}
				at = soon
			}
			if _, _, err := s.nextMigrationProbe(0, at); err != nil {
				t.Fatal(err)
			}
			if app.ownsProbeResponder(holder) {
				t.Fatal("responder kept after its response landed or a PTO passed")
			}
		})
	}
}

// TestPromotionKeepsLastResponse: a responder promoted into the slot hands
// over its last response's send time and packet with its CID, so when a newer
// probe displaces the candidate back into a responder, CID pressure still
// waits for that response instead of evicting it at once.
func TestPromotionKeepsLastResponse(t *testing.T) {
	_, s := probePair(t, wire.Version1)
	now := time.Unix(101, 0)
	app := s.multipath.paths[0].application
	var err error
	if app.migration, err = newMigrationSelection(*app.network); err != nil {
		t.Fatal(err)
	}
	m := app.migration
	peers := s.multipath.path(0).peer
	tuple := pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 500)}
	r, err := m.responder(tuple, true, true, 3600, now, time.Second)
	if err != nil || r == nil {
		t.Fatal(err)
	}
	for _, b := range []byte{1, 3} {
		if err := r.queueResponse(wire.PathResponseFrame{Data: [8]byte{b}}); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if raw, _, err := s.nextMigrationProbe(0, now); err != nil || raw == nil {
			t.Fatal("setup: responder didn't answer", err)
		}
	}
	if r.respondedPN == 0 || !r.hasPeerSequence {
		t.Fatal("setup: no stamped response on a reserved CID")
	}
	held := r.peerSequence
	for other, id := range peers.active {
		if other != peers.current && other != held {
			id.used = true
			peers.setActive(other, id)
		}
	}
	// A probe from the responder's tuple takes the slot.
	candidate, err := m.observeProbingAuthenticated(tuple, 20, false, 1200, now, time.Second, false)
	if err != nil || candidate == nil || m.candidate != candidate {
		t.Fatal("setup: promotion candidate", err)
	}
	candidate.freshCID = true
	s.promoteResponder(0, app, candidate)
	if candidate.respondedAt != r.respondedAt || candidate.respondedPN != r.respondedPN || candidate.responseLanded {
		t.Fatal("promotion dropped the last response", candidate.respondedAt, candidate.respondedPN)
	}
	if candidate.peerSequence != held {
		t.Fatal("setup: CID not handed over")
	}
	// A newer probe displaces it back into a responder.
	other, err := m.observeProbingAuthenticated(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 600)}, 21, false, 1200, now, time.Second, false)
	if err != nil || other == nil || m.candidate == candidate {
		t.Fatal("setup: displacing probe", err)
	}
	m.adoptResponder(candidate, now, time.Second)
	if !app.ownsProbeResponder(candidate) {
		t.Fatal("setup: displaced candidate not adopted")
	}
	owing, err := m.responder(pathTuple{probeServer, netip.AddrPortFrom(probeClient.Addr(), 700)}, true, true, 3600, now, time.Second)
	if err != nil || owing == nil {
		t.Fatal(err)
	}
	if err := owing.queueResponse(wire.PathResponseFrame{Data: [8]byte{4}}); err != nil {
		t.Fatal(err)
	}
	soon := now.Add(max(app.sent.RTT.Smoothed, 50*time.Millisecond))
	if _, _, err := s.nextMigrationProbe(0, soon); err != nil {
		t.Fatal(err)
	}
	if !app.ownsProbeResponder(candidate) {
		t.Fatal("evicted a responder whose last response may still be in flight")
	}
}

// TestRetirePriorToLeavingOnlySentIDsBaseConn: the same on a connection that
// never activated the path layer.
func TestRetirePriorToLeavingOnlySentIDsBaseConn(t *testing.T) {
	params := streamParameters()
	params.ActiveConnectionIDLimit = 8
	c, s := testPair(t, wire.Version1, params)
	drivePair(t, c, s, false, false)
	if s.multipath != nil {
		t.Skip("path layer active by default")
	}
	var top uint64
	for seq := range s.peerIDs.active {
		top = max(top, seq)
	}
	if top == 0 {
		t.Fatal("setup: no spare peer CIDs")
	}
	for seq := range s.peerIDs.active {
		if seq == s.peerIDs.current {
			continue
		}
		holder := &migrationCandidate{}
		id := s.peerIDs.active[seq]
		id.reservation, id.used = holder, true
		s.peerIDs.setActive(seq, id)
	}
	id := s.peerIDs.active[top]
	raw := makePeerPacket(t, c, applicationSpace, 7000, wire.NewConnectionIDFrame{Sequence: top, RetirePriorTo: top, ConnectionID: id.cid, StatelessResetToken: id.token})
	err := s.HandleDatagram(raw, time.Unix(101, 0))
	var te *TransportError
	if !errors.As(err, &te) || te.Code != 0x10 {
		t.Fatal("want NO_VIABLE_PATH for no CID left, got", err)
	}
}
