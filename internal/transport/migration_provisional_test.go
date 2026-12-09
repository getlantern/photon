package transport

import (
	"bytes"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// A server sends to a rebinding peer's new address as soon as a newer
// non-probing packet nominates it, within that address's anti-amplification
// limit, and goes back to the validated address when a newer packet comes
// from it or when validation fails (RFC 9000 §9.3, §9.3.1, §9.3.2).
func TestRebindingSendsBeforeValidation(t *testing.T) {
	for _, end := range []string{"old-path-packet", "old-path-older", "expiry", "probe-expiry", "packet-at-expiry", "lift", "validated"} {
		t.Run(end, func(t *testing.T) {
			client, server := sendingPathPair(t, wire.Version1)
			local := netip.MustParseAddrPort("192.0.2.2:443")
			old := netip.MustParseAddrPort("192.0.2.1:444")
			changed := netip.MustParseAddrPort("192.0.2.1:445")
			if err := server.bindPreparedPath(1, local, old); err != nil {
				t.Fatal(err)
			}
			a := server.multipath.paths[1].application
			a.validation.state = PathValidated
			a.budget.Validate()
			server.config.allowCandidateMigration = true
			now := time.Unix(101, 0)
			pn := uint64(0)
			seal := func(frames ...wire.Frame) []byte {
				t.Helper()
				var payload []byte
				for _, f := range frames {
					var err error
					if payload, err = f.Append(payload); err != nil {
						t.Fatal(err)
					}
				}
				payload = append(payload, make([]byte, 100)...)
				state := client.multipath.paths[1]
				raw := sealPathPayload(t, client.writeKeys(applicationSpace), state.peer.active[state.peer.current].cid, 1, pn, payload)
				pn++
				return raw
			}
			deliver := func(remote netip.AddrPort, raw []byte) int {
				t.Helper()
				if err := server.handleBoundMultipathPacket(raw, local, remote, now); err != nil {
					t.Fatal(err)
				}
				now = now.Add(time.Millisecond)
				return len(raw)
			}
			send := func(remote netip.AddrPort, frames ...wire.Frame) int {
				t.Helper()
				return deliver(remote, seal(frames...))
			}
			challenge := func() (wire.PathChallengeFrame, int) {
				t.Helper()
				raw, _, err := server.nextMigrationProbe(1, now)
				if err != nil || raw == nil {
					t.Fatal("challenge", err)
				}
				decoded, err := client.decodeMultipathPacket(raw, now)
				if err != nil || decoded == nil {
					t.Fatal(err)
				}
				f, ok := decoded.frames[0].(wire.PathChallengeFrame)
				if !ok {
					t.Fatal("not a challenge", decoded.frames)
				}
				return f, len(raw)
			}
			send(old, wire.PingFrame{})
			validated := *a.budget
			if !validated.Validated() {
				t.Fatal("fixture path not validated")
			}
			// Sent before the rebinding, delivered after it.
			older := seal(wire.StreamFrame{StreamID: 0, Data: []byte("reordered"), Fin: true})
			// A newer non-probing packet from a new port nominates it.
			received := send(changed, wire.PingFrame{})
			candidate := a.migration.candidate
			if candidate == nil || a.migration.provisional != candidate || a.network.remote != changed {
				t.Fatal("sending didn't move to the nominated address", a.network.remote)
			}
			if a.budget.Validated() || a.budget.credit != uint64(3*received) {
				t.Fatal("provisional sends not held to the new address's allowance", a.budget.credit)
			}
			// Ordinary data goes there, and stops at three times what came
			// from it.
			for i := range uint64(40) {
				if err := server.queueFrameOnPath(1, wire.StreamFrame{StreamID: 1, Offset: 100 * i, Data: make([]byte, 100)}); err != nil {
					t.Fatal(err)
				}
			}
			sent := 0
			for {
				raw, err := server.nextPacketOnPath(1, now)
				if err != nil {
					t.Fatal(err)
				}
				if raw == nil {
					break
				}
				if a.network.remote != changed {
					t.Fatal("packet went to", a.network.remote)
				}
				sent += len(raw)
			}
			if sent < 3*received/2 || sent > 3*received {
				t.Fatal("provisional sends", sent, "for", received, "received")
			}
			// The candidate's challenges draw on that same allowance, not on
			// one of their own, which the data didn't spend: a further packet
			// from the peer credits both, and the probe debits the path's.
			// (A reset pacer leaves the budget as the only gate.)
			send(changed, wire.PingFrame{})
			*a.pacer = recovery.Pacer{}
			before := a.budget.credit
			first, size := challenge()
			if a.budget.credit != before-uint64(size) {
				t.Fatal("probe not charged to the path's allowance", size, before, a.budget.credit)
			}
			switch end {
			case "old-path-packet":
				// The peer is still on the old address: a newer packet from
				// it moves sending straight back, and is processed there.
				if err := server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
					t.Fatal(err)
				}
				// A packet on the new address first: it mustn't move the CID's
				// record off the validated address.
				send(changed, wire.PingFrame{})
				before := a.space.received.Expected()
				send(old, wire.StreamFrame{StreamID: 0, Data: []byte("still here"), Fin: true})
				if a.network.remote != old || a.migration.provisional != nil || !a.budget.Validated() {
					t.Fatal("newer packet from the validated address didn't move sending back", a.network.remote)
				}
				if a.space.received.Expected() <= before {
					t.Fatal("packet from the validated address not recorded")
				}
				if _, err := server.AcceptStream(false); err != nil {
					t.Fatal("stream on the validated address not delivered", err)
				}
			case "old-path-older":
				// A packet the peer sent before rebinding, reordered: ordinary
				// traffic on the validated address, with sending staying put.
				deliver(old, older)
				if a.network.remote != changed || a.migration.provisional != candidate {
					t.Fatal("an older packet moved sending", a.network.remote)
				}
				if _, err := server.AcceptStream(false); err != nil {
					t.Fatal("reordered stream from the validated address dropped", err)
				}
			case "probe-expiry":
				// Expiry seen first when the next probe is due still takes
				// sending back.
				if _, _, err := server.nextMigrationProbe(1, candidate.validation.expires); err != nil {
					t.Fatal(err)
				}
				if a.network.remote != old || a.migration.provisional != nil || !a.budget.Validated() {
					t.Fatal("expiry at the probe didn't restore the validated address", a.network.remote)
				}
			case "packet-at-expiry":
				// A packet from the new address once validation has run out:
				// the expired candidate's place goes to a new one, whose budget
				// is the only allowance there.
				now = candidate.validation.expires
				got := send(changed, wire.PingFrame{})
				next := a.migration.candidate
				if next == nil || next == candidate || a.migration.provisional != next || a.budget.credit != uint64(3*got) || a.network.remote != changed {
					t.Fatal("expired candidate not replaced", a.budget.credit, a.network.remote)
				}
			case "lift":
				// The answer to the short probe proves the address: the path's
				// allowance is lifted, though the move waits for a full-size
				// probe, which now goes out at once.
				send(changed, wire.PathResponseFrame{Data: first.Data})
				if a.migration.provisional != candidate || !a.budget.Validated() {
					t.Fatal("answered probe didn't lift the provisional allowance")
				}
				now = candidate.validation.next
				*a.pacer = recovery.Pacer{}
				if _, size := challenge(); size != 1200 {
					t.Fatal("next probe not full size", size)
				}
			case "expiry":
				if err := server.expireMultipathPaths(candidate.validation.expires); err != nil {
					t.Fatal(err)
				}
				if a.network.remote != old || a.migration.provisional != nil || !a.budget.Validated() || a.budget.credit != validated.credit {
					t.Fatal("failed validation didn't restore the validated address", a.network.remote)
				}
			case "validated":
				// The data spent the allowance, so the first challenge can't be
				// padded to 1200 bytes and the path needs a full-size one too
				// (RFC 9000 §8.2.1): the peer keeps sending, which grows it.
				for i := 0; i < 20 && a.migration.provisional != nil; i++ {
					send(changed, wire.PingFrame{})
					raw, _, err := server.nextMigrationProbe(1, now)
					if err != nil {
						t.Fatal(err)
					}
					if raw == nil {
						// Challenges are paced a PTO apart.
						if next := candidate.validation.next; next.After(now) {
							now = next
						}
						continue
					}
					decoded, err := client.decodeMultipathPacket(raw, now)
					if err != nil || decoded == nil {
						t.Fatal(err)
					}
					if challenge, ok := decoded.frames[0].(wire.PathChallengeFrame); ok {
						// The peer's own challenge rides ahead of the answer:
						// the commit keeps the response queued for it.
						send(changed, wire.PathChallengeFrame{Data: [8]byte{7}}, wire.PathResponseFrame{Data: challenge.Data})
					}
				}
				if a.network.remote != changed || a.migration.provisional != nil || !a.budget.Validated() || a.migration.validated.remote != changed {
					t.Fatal("validation didn't complete the move", a.network.remote)
				}
				if !a.hasPathResponse() {
					t.Fatal("commit dropped the answer to the peer's challenge")
				}
			}
		})
	}
}

// provisionalFixture is a server path on old, with a client able to send on
// any tuple, for tests of what the path keeps per tuple while sending
// provisionally.
type provisionalFixture struct {
	t                 *testing.T
	client, server    *Conn
	a                 *pathApplication
	local, old, newer netip.AddrPort
	now               time.Time
	pn                uint64
	id                uint64 // the path, 1 unless newProvisionalFixtureOn says
	clientHome        uint64 // the client's CID sequence before freshProvisional
}

func newProvisionalFixture(t *testing.T) *provisionalFixture {
	t.Helper()
	return newProvisionalFixtureOn(t, 1)
}

func newProvisionalFixtureOn(t *testing.T, id uint64) *provisionalFixture {
	t.Helper()
	client, server := sendingPathPair(t, wire.Version1)
	f := &provisionalFixture{t: t, client: client, server: server, now: time.Unix(101, 0), id: id,
		local: netip.MustParseAddrPort("192.0.2.2:443"), old: netip.MustParseAddrPort("192.0.2.1:444"), newer: netip.MustParseAddrPort("192.0.2.1:445")}
	if err := server.bindPreparedPath(id, f.local, f.old); err != nil {
		t.Fatal(err)
	}
	f.a = server.multipath.paths[id].application
	f.a.validation.state = PathValidated
	f.a.budget.Validate()
	server.config.allowCandidateMigration = true
	return f
}

func (f *provisionalFixture) send(remote netip.AddrPort, frames ...wire.Frame) {
	f.t.Helper()
	var payload []byte
	for _, fr := range frames {
		var err error
		if payload, err = fr.Append(payload); err != nil {
			f.t.Fatal(err)
		}
	}
	payload = append(payload, make([]byte, 100)...)
	state := f.client.multipath.paths[f.id]
	raw := sealPathPayload(f.t, f.client.writeKeys(applicationSpace), state.peer.active[state.peer.current].cid, uint32(f.id), f.pn, payload)
	f.pn++
	if err := f.server.handleBoundMultipathPacket(raw, f.local, remote, f.now); err != nil {
		f.t.Fatal(err)
	}
	f.now = f.now.Add(time.Millisecond)
}

// answeredOn reports whether the server's migration datagrams carry a
// PATH_RESPONSE with token to remote, skipping those to other tuples, and
// that none carries it elsewhere.
func (f *provisionalFixture) answeredOn(remote netip.AddrPort, token [8]byte) bool {
	f.t.Helper()
	found := false
	for range 8 {
		raw, tuple, err := f.server.nextMigrationProbe(1, f.now)
		if err != nil {
			f.t.Fatal(err)
		}
		if raw == nil {
			break
		}
		decoded, err := f.client.decodeMultipathPacket(raw, f.now)
		if err != nil || decoded == nil {
			f.t.Fatal(err)
		}
		for _, fr := range decoded.frames {
			if r, ok := fr.(wire.PathResponseFrame); ok && r.Data == token {
				if tuple.remote != remote {
					f.t.Fatal("response sent to", tuple.remote)
				}
				found = true
			}
		}
	}
	return found
}

// A peer that moves to another IP on its established CID gets packets there
// at once (RFC 9000 §9.3), within the new address's amplification budget,
// and the switch starts that network path's recovery afresh (§9.4). Going
// back, when the peer returns, crosses an IP again and starts over too.
func TestIPChangeSendsBeforeValidation(t *testing.T) {
	f := newProvisionalFixture(t)
	f.server.config.allowIPMigration = true
	moved := netip.MustParseAddrPort("192.0.2.9:444")
	f.send(f.old, wire.PingFrame{})
	f.a.sent.RTT.Update(40*time.Millisecond, 0, 0, true) // the old path's
	search, err := newMTUSearch(1452)
	if err != nil {
		t.Fatal(err)
	}
	search.confirmed = 1400 // the old path's
	f.a.mtu = &search
	f.send(moved, wire.PingFrame{})
	candidate := f.a.migration.candidate
	if candidate == nil || f.a.migration.provisional != candidate || f.a.network.remote != moved || f.a.budget.Validated() {
		t.Fatal("no provisional send to the new IP")
	}
	if f.a.sent.RTT.Sampled || f.a.mtu.confirmed != minimumQUICMTU {
		t.Fatal("the new IP inherited the old path's RTT or MTU")
	}
	if p := f.a.migration.previous; p == nil || p.tuple.remote != f.old {
		t.Fatal("the old path isn't challenged (§9.3.3)")
	}
	if err := f.server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	if raw, err := f.server.nextPacketOnPath(1, f.now); err != nil || raw == nil {
		t.Fatal("nothing sent to the new IP", err)
	}
	f.a.sent.RTT.Update(10*time.Millisecond, 0, 0, true) // the new path's
	// A newer packet from the old address un-nominates the candidate:
	// sending goes back, to another IP again.
	f.send(f.old, wire.PingFrame{})
	if f.a.migration.provisional != nil || f.a.network.remote != f.old {
		t.Fatal("sending didn't go back to the old address")
	}
	if f.a.sent.RTT.Sampled {
		t.Fatal("the old address kept the new IP's RTT")
	}
	// The peer, or copies of its packets, alternating between the two IPs
	// can't reset the path at every flip: another switch to an IP waits
	// for validation until the hold ends.
	f.send(moved, wire.PingFrame{})
	if f.a.migration.candidate == nil || f.a.migration.provisional != nil || f.a.network.remote != f.old {
		t.Fatal("switched to another IP again within the hold")
	}
	f.now = f.a.migration.ipSwitchHold
	f.send(moved, wire.PingFrame{})
	if f.a.migration.provisional == nil || f.a.network.remote != moved {
		t.Fatal("no switch once the hold ended")
	}
}

// A peer that moves on a fresh CID gets packets at its new address at once
// too (RFC 9000 §9.3), on a CID reserved for that address: the established
// CID went to the old address only, and neither may reach the other's
// address (§9.5). Answers to challenges from the old address still carry
// the established CID, and sending back there does too.
func TestFreshCIDSendsBeforeValidation(t *testing.T) {
	f := newProvisionalFixture(t)
	candidate, home := f.freshProvisional()
	peers := f.server.multipath.paths[1].peer
	homeCID := peers.active[home].cid
	if f.a.network.remote != f.newer {
		t.Fatal("sending didn't move")
	}
	freshCID := peers.active[candidate.peerSequence].cid
	if peers.current != home || candidate.peerSequence == home {
		t.Fatal("the move changed the established CID")
	}
	carries := func(raw, cid []byte) bool { return len(raw) > len(cid) && bytes.Equal(raw[1:1+len(cid)], cid) }
	if err := f.server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	raw, err := f.server.nextPacketOnPath(1, f.now)
	if err != nil || raw == nil || !carries(raw, freshCID) || carries(raw, homeCID) {
		t.Fatal("ordinary packet to the new address didn't carry its CID", err)
	}
	// Sent, it is marked so: when released it is retired, never reused.
	if !peers.active[candidate.peerSequence].used {
		t.Fatal("the new address's CID isn't marked sent")
	}
	// The old address is challenged (§9.3.3), and answered, on its CID.
	f.send(f.old, wire.PathChallengeFrame{Data: [8]byte{9}})
	toOld := 0
	for range 8 {
		raw, tuple, err := f.server.nextMigrationProbe(1, f.now)
		if err != nil {
			t.Fatal(err)
		}
		if raw == nil {
			break
		}
		if tuple.remote == f.old {
			toOld++
			if !carries(raw, homeCID) || carries(raw, freshCID) {
				t.Fatal("datagram to the old address didn't carry its CID")
			}
		} else if carries(raw, homeCID) {
			t.Fatal("the established CID went to another address")
		}
	}
	if toOld == 0 {
		t.Fatal("nothing sent to the old address")
	}
	// A newer packet from the old address: sending goes back, on its CID.
	f.send(f.old, wire.PingFrame{})
	if f.a.migration.provisional != nil || f.a.network.remote != f.old {
		t.Fatal("sending didn't go back")
	}
	if err := f.server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
		t.Fatal(err)
	}
	raw, err = f.server.nextPacketOnPath(1, f.now)
	if err != nil || raw == nil || !carries(raw, homeCID) || carries(raw, freshCID) {
		t.Fatal("packet back on the old address didn't carry its CID", err)
	}
	// The candidate's CID, sent to the new address, is never freed for
	// reuse: it is retired when the candidate goes.
	f.now = candidate.validation.expires
	if _, _, err := f.server.nextMigrationProbe(1, f.now); err != nil {
		t.Fatal(err)
	}
	if id, ok := peers.active[candidate.peerSequence]; ok && id.reservation == nil {
		t.Fatal("the new address's CID was freed for reuse")
	}
}

// freshProvisional moves f's client to a CID of the server's it hadn't used
// and nominates newer from it, leaving the server sending there
// provisionally on a reserved CID. It returns the candidate and the
// established CID's sequence.
func (f *provisionalFixture) freshProvisional() (*migrationCandidate, uint64) {
	f.t.Helper()
	f.server.config.allowFreshCIDMigration = true
	f.send(f.old, wire.PingFrame{})
	// The server has sent on its established CID, as any connection has.
	if err := f.server.queueFrameOnPath(f.id, wire.PingFrame{}); err != nil {
		f.t.Fatal(err)
	}
	if raw, err := f.server.nextPacketOnPath(f.id, f.now); err != nil || raw == nil {
		f.t.Fatal("no packet on the established CID", err)
	}
	home := f.server.multipath.paths[f.id].peer.current
	clientPeers := f.client.multipath.paths[f.id].peer
	f.clientHome = clientPeers.current
	moved := false
	for seq, id := range clientPeers.active {
		if seq != clientPeers.current && !id.used {
			clientPeers.current, moved = seq, true
			break
		}
	}
	if !moved {
		f.t.Fatal("no unused CID to move on")
	}
	f.send(f.newer, wire.PingFrame{})
	candidate := f.a.migration.candidate
	if candidate == nil || !candidate.freshCID || f.a.migration.provisional != candidate {
		f.t.Fatal("fresh-CID move not provisional")
	}
	return candidate, home
}

// sendProvisional sends one ordinary packet where sending goes, as any move
// has before its commit: its CID is sent from then on.
func (f *provisionalFixture) sendProvisional() {
	f.t.Helper()
	if err := f.server.queueFrameOnPath(f.id, wire.PingFrame{}); err != nil {
		f.t.Fatal(err)
	}
	if raw, err := f.server.nextPacketOnPath(f.id, f.now); err != nil || raw == nil {
		f.t.Fatal("nothing sent", err)
	}
}

// After a fresh-CID move's switch, nothing sent to its new tuple carries the
// established CID, or any CID the old tuple may see (RFC 9000 §9.5): not a
// candidate a later packet there makes, not a responder going back hands
// that tuple's answers to, and not after the peer revokes the reservation.
func TestFreshCIDTupleStaysUnlinked(t *testing.T) {
	carries := func(raw, cid []byte) bool { return len(raw) > len(cid) && bytes.Equal(raw[1:1+len(cid)], cid) }
	// drain sends whatever the path and its probes have, failing if any
	// datagram to the new tuple carries cid.
	drain := func(t *testing.T, f *provisionalFixture, cid []byte) {
		t.Helper()
		if err := f.server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
			t.Fatal(err)
		}
		if raw, err := f.server.nextPacketOnPath(1, f.now); err != nil {
			t.Fatal(err)
		} else if raw != nil && f.a.network.remote == f.newer && carries(raw, cid) {
			t.Fatal("packet to the new tuple carried the old tuple's CID")
		}
		for range 8 {
			raw, tuple, err := f.server.nextMigrationProbe(1, f.now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
			if tuple.remote == f.newer && carries(raw, cid) {
				t.Fatal("probe to the new tuple carried the old tuple's CID")
			}
		}
	}
	revoke := func(t *testing.T, f *provisionalFixture, retirePriorTo uint64) {
		t.Helper()
		// Above every sequence the path has seen, retired ones included:
		// reusing one with another CID is a protocol violation.
		var highest uint64
		for binding := range f.server.multipath.peerHistory {
			if binding.path == 1 {
				highest = max(highest, binding.sequence)
			}
		}
		seq := highest + 1
		f.send(f.newer, wire.PingFrame{}, wire.PathNewConnectionIDFrame{PathID: 1, NewConnectionIDFrame: wire.NewConnectionIDFrame{Sequence: seq, RetirePriorTo: retirePriorTo, ConnectionID: []byte{9, 9, 9, 9, 9, 9, 9, byte(seq)}, StatelessResetToken: [16]byte{1, 2, byte(seq)}}})
	}
	t.Run("expiry", func(t *testing.T) {
		// The candidate expires while the peer keeps sending there: the
		// candidate its next packet makes is fresh too.
		f := newProvisionalFixture(t)
		candidate, home := f.freshProvisional()
		homeCID := f.server.multipath.paths[1].peer.active[home].cid
		f.now = candidate.validation.expires
		f.send(f.newer, wire.PingFrame{})
		if next := f.a.migration.candidate; next == nil || next == candidate || !next.freshCID {
			t.Fatal("the next candidate there isn't fresh")
		} else if !next.hasPeerSequence || next.peerSequence != candidate.peerSequence {
			t.Fatal("the next candidate didn't keep the CID the tuple has seen")
		}
		drain(t, f, homeCID)
	})
	t.Run("hand-off-back", func(t *testing.T) {
		// A challenge on the new tuple, then sending goes back: its answer
		// goes there on a CID of its own.
		f := newProvisionalFixture(t)
		_, home := f.freshProvisional()
		homeCID := f.server.multipath.paths[1].peer.active[home].cid
		f.send(f.newer, wire.PingFrame{}, wire.PathChallengeFrame{Data: [8]byte{7}})
		f.send(f.old, wire.PingFrame{})
		if f.a.migration.provisional != nil || f.a.network.remote != f.old {
			t.Fatal("didn't go back")
		}
		drain(t, f, homeCID)
	})
	t.Run("hand-off-back-answered", func(t *testing.T) {
		// Going back hands the new tuple's queued answer to a responder on
		// the CID that tuple has seen, which it takes over: no spare needed,
		// so the answer goes at once even from a peer that issues 2 CIDs.
		f := newProvisionalFixture(t)
		candidate, _ := f.freshProvisional()
		movedCID := f.server.multipath.paths[1].peer.active[candidate.peerSequence].cid
		f.sendProvisional() // sent, the CID is never freed for reuse
		f.send(f.newer, wire.PingFrame{}, wire.PathChallengeFrame{Data: [8]byte{7}})
		f.send(f.old, wire.PingFrame{})
		f.a.migration.previous = nil // the old tuple's check: tested elsewhere
		answered := false
		for range 8 {
			raw, tuple, err := f.server.nextMigrationProbe(1, f.now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
			if tuple.remote == f.newer {
				if !carries(raw, movedCID) {
					t.Fatal("answer to the new tuple didn't carry the CID it has seen")
				}
				answered = true
			}
		}
		if !answered {
			t.Fatal("the new tuple's challenge unanswered")
		}
	})
	t.Run("return-reusing-cid", func(t *testing.T) {
		// After the commit the peer comes back to the old tuple on the CID
		// it used on the new one: it linked them itself, so §9.5 lets the
		// path reuse its current CID there, and sending moves at once.
		f := newProvisionalFixture(t)
		candidate, _ := f.freshProvisional()
		f.sendProvisional()
		candidate.validation.state = PathValidated
		candidate.budget.Validate()
		if ok, err := f.server.commitPeerRebinding(1, candidate, f.now); !ok || err != nil {
			t.Fatal("commit", ok, err)
		}
		// The peer goes on there, which records its CID on the new tuple.
		f.send(f.newer, wire.PingFrame{})
		f.send(f.old, wire.PingFrame{})
		back := f.a.migration.candidate
		if back == nil || back.freshCID || f.a.migration.provisional != back || f.a.network.remote != f.old {
			t.Fatal("return on a reused CID not sent to at once")
		}
	})
	t.Run("revoked", func(t *testing.T) {
		// The peer retires the reservation: sending takes another or goes
		// back at once, never holding the path on an empty CID.
		f := newProvisionalFixture(t)
		candidate, home := f.freshProvisional()
		homeCID := f.server.multipath.paths[1].peer.active[home].cid
		revoke(t, f, candidate.peerSequence+1)
		if _, id := f.server.multipath.paths[1].sendingID(); len(id.cid) == 0 {
			t.Fatal("the path holds its output on an empty CID")
		}
		drain(t, f, homeCID)
	})
	t.Run("old-after-commit", func(t *testing.T) {
		// After the commit the new tuple's CID is current: a challenge from
		// the old tuple is answered there on a CID other than it.
		f := newProvisionalFixture(t)
		candidate, _ := f.freshProvisional()
		peers := f.server.multipath.paths[1].peer
		f.sendProvisional()
		candidate.validation.state = PathValidated
		candidate.budget.Validate()
		if ok, err := f.server.commitPeerRebinding(1, candidate, f.now); !ok || err != nil {
			t.Fatal("commit", ok, err)
		}
		f.a.migration.previous = nil // its CID is the old one: tested elsewhere
		if err := f.server.retireMigrationReservations(1, nil); err != nil {
			t.Fatal(err)
		}
		newCID := peers.active[peers.current].cid
		// The peer replaces the retired CID, leaving a spare to answer on;
		// without one, the answer waits rather than link the tuples.
		f.send(f.newer, wire.PingFrame{})
		revoke(t, f, 0)
		// The peer challenges from the old tuple on the CID it used there:
		// had it reused the new tuple's, it would have linked them itself.
		f.client.multipath.paths[1].peer.current = f.clientHome
		f.send(f.old, wire.PathChallengeFrame{Data: [8]byte{5}})
		answered := false
		for range 8 {
			raw, tuple, err := f.server.nextMigrationProbe(1, f.now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
			if tuple.remote == f.old {
				answered = true
				if carries(raw, newCID) {
					t.Fatal("answer to the old tuple carried the new tuple's CID")
				}
			}
		}
		if !answered {
			t.Fatal("challenge from the old tuple unanswered")
		}
	})
	t.Run("challenge-at-expiry", func(t *testing.T) {
		// A probing-only challenge from the new tuple is what notices the
		// candidate's expiry: sending goes back, and the challenge's answer
		// goes to the new tuple on the CID it has seen, nothing queued yet.
		f := newProvisionalFixture(t)
		candidate, home := f.freshProvisional()
		peers := f.server.multipath.paths[1].peer
		movedCID, homeCID := peers.active[candidate.peerSequence].cid, peers.active[home].cid
		f.sendProvisional()
		f.now = candidate.validation.expires
		f.send(f.newer, wire.PathChallengeFrame{Data: [8]byte{3}})
		if f.a.migration.provisional != nil || f.a.network.remote != f.old {
			t.Fatal("expiry didn't send back")
		}
		f.a.migration.previous = nil
		answered := false
		for range 8 {
			raw, tuple, err := f.server.nextMigrationProbe(1, f.now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
			if tuple.remote == f.newer {
				if carries(raw, homeCID) || !carries(raw, movedCID) {
					t.Fatal("answer to the new tuple didn't carry the CID it has seen")
				}
				answered = true
			}
		}
		if !answered {
			t.Fatal("challenge at expiry unanswered")
		}
	})
	t.Run("revoked-with-challenge", func(t *testing.T) {
		// One packet from the new tuple revokes the reservation, leaving no
		// spare, then challenges: sending goes back only after the packet,
		// so the challenge is answered where it arrived or not at all, never
		// at the old tuple, and never on a CID the old tuple sees.
		f := newProvisionalFixture(t)
		f.freshProvisional()
		peers := f.server.multipath.paths[1].peer
		var highest uint64
		for binding := range f.server.multipath.peerHistory {
			if binding.path == 1 {
				highest = max(highest, binding.sequence)
			}
		}
		seq := highest + 1
		token := [8]byte{4}
		f.send(f.newer, wire.PathNewConnectionIDFrame{PathID: 1, NewConnectionIDFrame: wire.NewConnectionIDFrame{Sequence: seq, RetirePriorTo: seq, ConnectionID: []byte{9, 9, 9, 9, 9, 9, 9, byte(seq)}, StatelessResetToken: [16]byte{1, 2, byte(seq)}}}, wire.PathChallengeFrame{Data: token})
		if f.a.migration.provisional != nil || f.a.network.remote != f.old {
			t.Fatal("setup: sending didn't go back for want of a spare")
		}
		currentCID := peers.active[peers.current].cid
		for range 8 {
			raw, tuple, err := f.server.nextMigrationProbe(1, f.now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				break
			}
			// Before decoding: the client can't decode a packet on the
			// current CID, which isn't one of its own here, so a forbidden
			// one would otherwise slip past as undecodable.
			if tuple.remote == f.newer && carries(raw, currentCID) {
				t.Fatal("datagram to the new tuple carried the current CID")
			}
			decoded, err := f.client.decodeMultipathPacket(raw, f.now)
			if err != nil || decoded == nil {
				continue
			}
			for _, fr := range decoded.frames {
				if r, ok := fr.(wire.PathResponseFrame); ok && r.Data == token && tuple.remote != f.newer {
					t.Fatal("challenge answered away from its arrival tuple", tuple.remote)
				}
			}
		}
		// Nor does the path, which sends to the old tuple now, hold it.
		for _, item := range f.a.space.queue {
			if r, ok := item.frame.(wire.PathResponseFrame); ok && r.Data == token && !item.acked {
				t.Fatal("challenge's answer queued for the old tuple")
			}
		}
		if f.a.migrationResponse != nil && f.a.migrationResponse.Data == token {
			t.Fatal("challenge's answer held for the old tuple")
		}
	})
	t.Run("established-retired", func(t *testing.T) {
		// The peer repeats the reservation's NEW_CONNECTION_ID with
		// retire_prior_to at it, retiring the established CID: the path still
		// sends on the reservation, and the RETIRE it owes doesn't fail the
		// connection for want of a current CID.
		// retire_prior_to at the reservation retires the established CID only
		// if it is the lower sequence; map order picks which, so build
		// fixtures until it is.
		var (
			f         *provisionalFixture
			candidate *migrationCandidate
			home      uint64
		)
		for range 50 {
			f = newProvisionalFixture(t)
			candidate, home = f.freshProvisional()
			if home < candidate.peerSequence {
				break
			}
		}
		if home >= candidate.peerSequence {
			t.Fatal("setup: no fixture with the established CID below the reservation")
		}
		f.sendProvisional()
		peers := f.server.multipath.paths[1].peer
		seq := candidate.peerSequence
		held := peers.active[seq]
		f.send(f.newer, wire.PingFrame{}, wire.PathNewConnectionIDFrame{PathID: 1, NewConnectionIDFrame: wire.NewConnectionIDFrame{Sequence: seq, RetirePriorTo: seq, ConnectionID: held.cid, StatelessResetToken: held.token}})
		if err := f.server.check(); err != nil {
			t.Fatal("connection failed", err)
		}
		if !f.server.multipath.paths[1].usable() || f.a.network.remote != f.newer {
			t.Fatal("the path stopped carrying traffic")
		}
		// The RETIRE goes on this path, not another that happens to exist.
		retiring := false
		for _, item := range f.a.space.queue {
			switch item.frame.(type) {
			case wire.PathRetireConnectionIDFrame, wire.RetireConnectionIDFrame:
				retiring = true
			}
		}
		if !retiring {
			t.Fatal("the RETIRE for the established CID isn't queued on the path")
		}
		if err := f.server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
			t.Fatal(err)
		}
		if raw, err := f.server.nextPacketOnPath(1, f.now); err != nil || raw == nil || !carries(raw, held.cid) {
			t.Fatal("no packet on the reservation", err)
		}
	})
	t.Run("shared-after-fresh", func(t *testing.T) {
		// After a fresh-CID move to the new tuple rolls back, the peer moves
		// there again on the CID it used on the old one, linking them itself
		// (§9.5). Going back again, an answer owed there goes on the shared
		// CID at once: the earlier move no longer marks the tuple separate.
		f := newProvisionalFixture(t)
		f.freshProvisional()
		f.send(f.old, wire.PingFrame{})
		if f.a.migration.leftFresh == nil {
			t.Fatal("setup: the fresh move isn't remembered")
		}
		f.client.multipath.paths[1].peer.current = f.clientHome
		f.send(f.newer, wire.PingFrame{})
		if p := f.a.migration.provisional; p == nil || p.freshCID || f.a.network.remote != f.newer {
			t.Fatal("setup: the shared-CID move isn't provisional")
		}
		f.send(f.newer, wire.PingFrame{}, wire.PathChallengeFrame{Data: [8]byte{6}})
		f.send(f.old, wire.PingFrame{})
		if f.a.migration.leftFresh != nil {
			t.Fatal("the earlier fresh move still marks the tuple")
		}
		f.a.migration.previous = nil
		if !f.answeredOn(f.newer, [8]byte{6}) {
			t.Fatal("answer on the shared CID stalled")
		}
	})
	t.Run("revoked-then-packet", func(t *testing.T) {
		// The revocation also retires the established CID, so current moves
		// to one the old tuple may now see: the new tuple must not.
		f := newProvisionalFixture(t)
		candidate, _ := f.freshProvisional()
		peers := f.server.multipath.paths[1].peer
		revoke(t, f, candidate.peerSequence+1)
		if _, _, err := f.server.nextMigrationProbe(1, f.now); err != nil {
			t.Fatal(err)
		}
		f.send(f.newer, wire.PingFrame{})
		drain(t, f, peers.active[peers.current].cid)
	})
}

// On path zero the connection's CID, which the base engine's packets carry,
// follows the switch to a fresh-CID move's address and back.
func TestFreshCIDProvisionalPathZero(t *testing.T) {
	_, server := sendingPathPair(t, wire.Version1)
	local := netip.MustParseAddrPort("192.0.2.2:443")
	old := netip.MustParseAddrPort("192.0.2.1:444")
	zero := server.multipath.paths[0]
	app := zero.application
	m, err := newMigrationSelection(pathTuple{local, old})
	if err != nil {
		t.Fatal(err)
	}
	app.migration, app.network = m, &pathTuple{local, old}
	now := time.Unix(101, 0)
	candidate, err := newMigrationCandidate(pathTuple{local, netip.MustParseAddrPort("192.0.2.1:445")}, 1200, now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	candidate.freshCID = true
	m.candidate, m.candidateNominated = candidate, true
	home := zero.peer.current
	server.settlePeerAddress(0, app, now)
	if m.provisional != candidate || !candidate.hasPeerSequence {
		t.Fatal("fresh-CID move not provisional")
	}
	if !bytes.Equal(server.peerCID, zero.peer.active[candidate.peerSequence].cid) {
		t.Fatal("the connection's CID didn't follow the switch")
	}
	m.candidate = nil
	server.settlePeerAddress(0, app, now)
	if m.provisional != nil || !bytes.Equal(server.peerCID, zero.peer.active[home].cid) {
		t.Fatal("the connection's CID didn't follow sending back")
	}
}

// A path whose fresh-CID reservation is gone before sending settles stays
// usable, since it settles back on its current CID, but a close is never
// sealed on it with a zero-length DCID meanwhile.
func TestFreshCIDPathWithoutCIDNoEmptyClose(t *testing.T) {
	_, server := sendingPathPair(t, wire.Version1)
	local := netip.MustParseAddrPort("192.0.2.2:443")
	old := netip.MustParseAddrPort("192.0.2.1:444")
	zero := server.multipath.paths[0]
	app := zero.application
	m, err := newMigrationSelection(pathTuple{local, old})
	if err != nil {
		t.Fatal(err)
	}
	app.migration, app.network = m, &pathTuple{local, old}
	now := time.Unix(101, 0)
	candidate, err := newMigrationCandidate(pathTuple{local, netip.MustParseAddrPort("192.0.2.1:445")}, 1200, now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	candidate.freshCID = true
	m.candidate, m.candidateNominated = candidate, true
	server.settlePeerAddress(0, app, now)
	if m.provisional != candidate {
		t.Fatal("fresh-CID move not provisional")
	}
	if id, ok := server.survivingPath(^uint64(0)); !ok || id != 0 {
		t.Fatal("setup: path zero isn't the surviving path", id, ok)
	}
	held := zero.peer.active[candidate.peerSequence]
	held.reservation, held.used = nil, true // sent, so no spare to settle on
	zero.peer.setActive(candidate.peerSequence, held)
	if id, ok := server.survivingPath(^uint64(0)); !ok || id != 0 {
		t.Fatal("a path that settles back on its current CID isn't usable", id, ok)
	}
	if path, raw, err := server.sealMultipathClose(wire.ConnectionCloseFrame{}); err == nil && path == 0 && raw != nil {
		t.Fatal("close sealed on the path without a CID")
	}
	// Once sending settles it goes back, on the current CID.
	server.settlePeerAddress(0, app, now)
	if _, id := zero.sendingID(); len(id.cid) == 0 || m.provisional != nil {
		t.Fatal("sending didn't settle back on the current CID")
	}
}

// The commit of a provisional fresh-CID move hands the established CID's
// retirement to the check of the old address the switch started (§9.3.3),
// rather than restarting it; once that check ends, or if it had, the CID is
// retired.
func TestFreshCIDProvisionalCommit(t *testing.T) {
	for _, answered := range []bool{false, true} {
		t.Run(fmt.Sprintf("answered=%v", answered), func(t *testing.T) {
			f := newProvisionalFixture(t)
			candidate, home := f.freshProvisional()
			peers := f.server.multipath.paths[1].peer
			probe := f.a.migration.previous
			if probe == nil || probe.tuple.remote != f.old || probe.reuseSequence != home {
				t.Fatal("the switch didn't challenge the old address on its CID")
			}
			if answered {
				f.a.migration.previous = nil
			}
			f.sendProvisional()
			candidate.validation.state = PathValidated
			candidate.budget.Validate()
			if ok, err := f.server.commitPeerRebinding(1, candidate, f.now); !ok || err != nil {
				t.Fatal("commit", ok, err)
			}
			if peers.current != candidate.peerSequence || f.a.network.remote != f.newer {
				t.Fatal("commit didn't adopt the move's CID")
			}
			if answered {
				if f.a.migration.previous != nil {
					t.Fatal("an answered check restarted")
				}
			} else if f.a.migration.previous != probe || peers.active[home].reservation != probe {
				t.Fatal("the running check didn't take over the old CID's retirement")
			}
			if err := f.server.retireMigrationReservations(1, nil); err != nil {
				t.Fatal(err)
			}
			if _, ok := peers.active[home]; ok == answered {
				t.Fatal("old CID retired while the check runs, or kept after it", ok)
			}
			f.a.migration.previous = nil
			if err := f.server.retireMigrationReservations(1, nil); err != nil {
				t.Fatal(err)
			}
			if _, ok := peers.active[home]; ok {
				t.Fatal("old CID outlived the check")
			}
		})
	}
}

// A black-hole fallback that starts revalidating the path while it sends to
// another IP provisionally restarts when sending goes back: the switch's MTU
// reset drops its challenge, which would otherwise leave validation pending
// with nothing to send, and a path other than path zero blocked.
func TestIPChangeRestartsFallbackValidation(t *testing.T) {
	f := newProvisionalFixture(t)
	f.server.config.allowIPMigration = true
	f.send(f.old, wire.PingFrame{})
	moved := netip.MustParseAddrPort("192.0.2.9:444")
	f.send(moved, wire.PingFrame{})
	if f.a.network.remote != moved {
		t.Fatal("no switch")
	}
	f.a.mtuNeedsValidation = true
	if err := f.server.validateMultipathPath(1); err != nil {
		t.Fatal(err)
	}
	if f.a.validation.state != PathValidating || f.a.mtuChallenge == nil {
		t.Fatal("no fallback revalidation")
	}
	f.send(f.old, wire.PingFrame{}) // sending goes back
	if f.a.network.remote != f.old {
		t.Fatal("no rollback")
	}
	if f.a.validation.state == PathValidating && f.a.mtuChallenge == nil {
		t.Fatal("revalidation left pending with no challenge")
	}
	if !f.a.mtuNeedsValidation {
		t.Fatal("fallback revalidation dropped")
	}
	if _, err := f.server.nextPacketOnPath(1, f.now); err != nil {
		t.Fatal(err)
	}
	if f.a.validation.state != PathValidating || f.a.mtuChallenge == nil {
		t.Fatal("fallback revalidation not restarted")
	}
}

// While the path sends to a rebinding peer's new port provisionally, each
// tuple keeps its own state: budgets, validation evidence, the responses
// owed on it, and CID records.
func TestProvisionalPerTupleState(t *testing.T) {
	t.Run("stale-budget", func(t *testing.T) {
		// A probe-first candidate, nominated, keeps what the path spent
		// on its address when a newer packet from the old one un-nominates
		// it: nominated again, it can't spend that credit twice.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PathChallengeFrame{Data: [8]byte{1}})
		f.send(f.newer, wire.PingFrame{})
		candidate := f.a.migration.candidate
		if candidate == nil || f.a.migration.provisional != candidate || !candidate.requiresNomination {
			t.Fatal("probe-first candidate not provisional")
		}
		if err := f.server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
			t.Fatal(err)
		}
		if raw, err := f.server.nextPacketOnPath(1, f.now); err != nil || raw == nil {
			t.Fatal(err)
		}
		spent := f.a.budget.credit
		f.send(f.old, wire.PingFrame{})
		if f.a.migration.provisional != nil || f.a.migration.candidate != candidate || candidate.budget.credit != spent {
			t.Fatal("un-nominated candidate kept a stale budget", candidate.budget.credit, spent)
		}
	})
	t.Run("path-validation", func(t *testing.T) {
		// An answer to the path's own challenge, sent to its validated
		// tuple, proves that tuple, not the provisional one.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		if f.a.migration.provisional == nil {
			t.Fatal("not provisional")
		}
		*f.a.validation = pathValidation{state: PathValidating, interval: time.Second}
		f.a.migration.validatedBudget = Amplification{}
		f.a.validation.recordSentTo(wire.PathChallengeFrame{Data: [8]byte{5}}, 1200, f.now, f.a.migration.validated)
		f.send(f.newer, wire.PathResponseFrame{Data: [8]byte{5}})
		if f.a.budget.Validated() || !f.a.migration.validatedBudget.Validated() {
			t.Fatal("the validated tuple's proof lifted the provisional one's limit")
		}
	})
	for _, mtu := range []bool{false, true} {
		name := "path-validation-provisional"
		if mtu {
			name += "-mtu"
		}
		t.Run(name, func(t *testing.T) {
			// A challenge the path sends while sending is provisional, as
			// a frame or as an MTU fallback's, goes to the provisional
			// tuple: its answer lifts that tuple's limit.
			f := newProvisionalFixture(t)
			f.a.mtuNeedsValidation = mtu
			provisionalChallenge(t, f)
		})
	}
	t.Run("handoff-no-slot", func(t *testing.T) {
		// Sending goes back with a response queued for the provisional
		// tuple and no responder slot free: the response stays queued on
		// the path rather than being lost.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		if f.a.migration.provisional == nil {
			t.Fatal("not provisional")
		}
		f.a.migration.candidate = nil
		for port := uint16(600); len(f.a.migration.responders) < maxProbeResponders; port++ {
			tuple := pathTuple{local: f.local, remote: netip.AddrPortFrom(f.old.Addr(), port)}
			r, err := newUncreditedMigrationCandidate(tuple, f.now, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			r.respondOnly = true
			f.a.migration.responders = append(f.a.migration.responders, r)
		}
		f.a.controlResponses.push(wire.PathResponseFrame{Data: [8]byte{6}})
		f.send(f.old, wire.PingFrame{})
		if f.a.network.remote != f.old {
			t.Fatal("sending didn't go back")
		}
		if !f.a.hasPathResponse() {
			t.Fatal("the response was lost")
		}
	})
	t.Run("handoff-overflow", func(t *testing.T) {
		// More responses than a responder holds: those past its queue stay
		// on the path rather than being lost.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		if f.a.migration.provisional == nil {
			t.Fatal("not provisional")
		}
		for i := range 12 {
			if err := f.server.queuePathResponse(1, wire.PathResponseFrame{Data: [8]byte{byte(20 + i)}}); err != nil {
				t.Fatal(err)
			}
		}
		f.send(f.old, wire.PingFrame{})
		if f.a.network.remote != f.old {
			t.Fatal("sending didn't go back")
		}
		if !f.a.hasPathResponse() {
			t.Fatal("responses past the responder's queue were lost")
		}
	})
	t.Run("old-challenge", func(t *testing.T) {
		// A challenge from the old address, the probe-first candidate's
		// sending provisional: no receive error, and the answer goes out
		// on the old address, where the challenge came in.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PathChallengeFrame{Data: [8]byte{1}})
		f.send(f.newer, wire.PingFrame{})
		if f.a.migration.provisional == nil {
			t.Fatal("not provisional")
		}
		f.send(f.old, wire.PathChallengeFrame{Data: [8]byte{8}})
		if f.a.network.remote != f.newer {
			t.Fatal("a probing packet moved sending")
		}
		if !f.answeredOn(f.old, [8]byte{8}) {
			t.Fatal("old address's challenge not answered there")
		}
	})
	t.Run("queued-response", func(t *testing.T) {
		// A response the path queued for a challenge from the old address
		// goes there after sending moves, not to the new one.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PathChallengeFrame{Data: [8]byte{6}}, wire.PingFrame{})
		if !f.a.hasPathResponse() {
			t.Fatal("no response queued")
		}
		f.send(f.newer, wire.PingFrame{})
		if f.a.migration.provisional == nil || f.a.hasPathResponse() {
			t.Fatal("response still queued on the path that now sends elsewhere")
		}
		if !f.answeredOn(f.old, [8]byte{6}) {
			t.Fatal("queued response not sent on the old address")
		}
	})
	t.Run("response-and-data", func(t *testing.T) {
		// A newer packet from the old address carrying a PATH_RESPONSE and
		// data: sending comes back, and the data is delivered.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		f.send(f.old, wire.PathResponseFrame{Data: [8]byte{9}}, wire.StreamFrame{StreamID: 0, Data: []byte("back"), Fin: true})
		if f.a.network.remote != f.old || f.a.migration.provisional != nil {
			t.Fatal("newer old-address packet didn't bring sending back")
		}
		if _, err := f.server.AcceptStream(false); err != nil {
			t.Fatal("data dropped", err)
		}
	})
	t.Run("rollback-reuses-candidate", func(t *testing.T) {
		// Sending leaves a probe-first candidate's address with a response
		// queued there: the candidate, which keeps that address's budget,
		// answers it, not a second responder with a copy of the budget.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PathChallengeFrame{Data: [8]byte{1}})
		f.send(f.newer, wire.PingFrame{})
		candidate := f.a.migration.candidate
		if f.a.migration.provisional != candidate {
			t.Fatal("not provisional")
		}
		f.send(f.newer, wire.PathChallengeFrame{Data: [8]byte{3}}, wire.PingFrame{})
		f.send(f.old, wire.PingFrame{})
		if f.a.migration.provisional != nil || f.a.migration.candidate != candidate {
			t.Fatal("rollback")
		}
		for _, r := range f.a.migration.responders {
			if r.tuple == candidate.tuple {
				t.Fatal("a second responder answers on the candidate's address")
			}
		}
		// It owes an earlier answer too, and the address's allowance limits
		// both: padding-only packets from the peer add credit without
		// nominating the address again.
		f.send(f.newer)
		f.send(f.newer)
		if !f.answeredOn(f.newer, [8]byte{3}) {
			t.Fatal("response not answered on its address")
		}
	})
	t.Run("challenge-at-expiry", func(t *testing.T) {
		// A challenge on the provisional tuple that is the first sign of
		// expiry: sending goes back, and the answer stays on the arrival
		// tuple.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		candidate := f.a.migration.candidate
		f.now = candidate.validation.expires
		f.send(f.newer, wire.PathChallengeFrame{Data: [8]byte{4}})
		if f.a.network.remote != f.old || f.a.hasPathResponse() {
			t.Fatal("expiry didn't take sending back, or the answer follows it")
		}
		if !f.answeredOn(f.newer, [8]byte{4}) {
			t.Fatal("challenge not answered on its arrival tuple")
		}
	})
	t.Run("commit-overflow", func(t *testing.T) {
		// Responses past the reserve at commit wait in the path's queue
		// rather than being lost.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		candidate := f.a.migration.candidate
		for i := range 8 {
			candidate.responseTail.push(wire.PathResponseFrame{Data: [8]byte{byte(10 + i)}})
		}
		candidate.responsePending = &wire.PathResponseFrame{Data: [8]byte{9}}
		f.a.controlResponses.push(wire.PathResponseFrame{Data: [8]byte{99}})
		candidate.validation.state = PathValidated
		candidate.budget.Validate()
		committed, err := f.server.commitPeerRebinding(1, candidate, f.now)
		if err != nil || !committed {
			t.Fatal("commit", committed, err)
		}
		found := false
		for _, item := range f.a.space.queue {
			if r, ok := item.frame.(wire.PathResponseFrame); ok && r.Data == [8]byte{99} {
				found = true
			}
		}
		if f.a.controlResponses.count != 8 || !found {
			t.Fatal("a response past the reserve was lost", f.a.controlResponses.count, found)
		}
	})
	t.Run("abandoned", func(t *testing.T) {
		// A PATH_ABANDON on the path sending provisionally ends its
		// migration state during dispatch, without a crash.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		if f.a.migration.provisional == nil {
			t.Fatal("not provisional")
		}
		var payload []byte
		payload, _ = (wire.PathAbandonFrame{PathID: 1}).Append(payload)
		payload = append(payload, make([]byte, 100)...)
		state := f.client.multipath.paths[1]
		raw := sealPathPayload(t, f.client.writeKeys(applicationSpace), state.peer.active[state.peer.current].cid, 1, f.pn, payload)
		_ = f.server.handleBoundMultipathPacket(raw, f.local, f.newer, f.now)
	})
	t.Run("revalidating", func(t *testing.T) {
		// The path revalidates, as an MTU fallback has it, while sending
		// provisionally: a newer packet from the validated address still
		// brings sending back and is delivered.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		if f.a.migration.provisional == nil {
			t.Fatal("not provisional")
		}
		f.a.validation.state = PathValidating
		f.send(f.old, wire.StreamFrame{StreamID: 0, Data: []byte("mtu"), Fin: true})
		if f.a.network.remote != f.old || f.a.migration.provisional != nil {
			t.Fatal("validated address's packet dropped while revalidating")
		}
		if _, err := f.server.AcceptStream(false); err != nil {
			t.Fatal("data dropped", err)
		}
	})
	t.Run("commit-keeps-primary", func(t *testing.T) {
		// A primary answer left on the path, by a hand-off that couldn't
		// move it, survives a provisional commit whose candidate owes none.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		candidate := f.a.migration.candidate
		if f.a.migration.provisional != candidate || candidate.responsePending != nil {
			t.Fatal("not provisional, or the candidate owes an answer")
		}
		f.a.migrationResponse = &wire.PathResponseFrame{Data: [8]byte{7}}
		candidate.validation.state = PathValidated
		candidate.budget.Validate()
		committed, err := f.server.commitPeerRebinding(1, candidate, f.now)
		if err != nil || !committed {
			t.Fatal("commit", committed, err)
		}
		if f.a.migrationResponse == nil || f.a.migrationResponse.Data != [8]byte{7} {
			t.Fatal("the path's primary answer was lost")
		}
	})
	t.Run("commit-cid", func(t *testing.T) {
		// The packet completing validation on the new tuple records its CID
		// there, so a later rebinding on it isn't taken for a fresh one.
		f := newProvisionalFixture(t)
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		candidate := f.a.migration.candidate
		for i := 0; i < 20 && f.a.migration.provisional != nil; i++ {
			raw, _, err := f.server.nextMigrationProbe(1, f.now)
			if err != nil {
				t.Fatal(err)
			}
			if raw == nil {
				if next := candidate.validation.next; next.After(f.now) {
					f.now = next
				}
				f.send(f.newer, wire.PingFrame{})
				continue
			}
			decoded, err := f.client.decodeMultipathPacket(raw, f.now)
			if err != nil || decoded == nil {
				t.Fatal(err)
			}
			if ch, ok := decoded.frames[0].(wire.PathChallengeFrame); ok {
				f.send(f.newer, wire.PathResponseFrame{Data: ch.Data})
			}
		}
		state := f.client.multipath.paths[1]
		cid := state.peer.active[state.peer.current].cid
		if f.a.migration.validated.remote != f.newer || !f.server.multipath.paths[1].local.receivedOn(cid, *f.a.network) {
			t.Fatal("committing packet's CID not recorded on the validated tuple")
		}
	})
}

func provisionalChallenge(t *testing.T, f *provisionalFixture) {
	t.Helper()
	f.send(f.old, wire.PingFrame{})
	f.send(f.newer, wire.PingFrame{})
	if f.a.migration.provisional == nil {
		t.Fatal("not provisional")
	}
	f.send(f.newer)
	f.send(f.newer)
	*f.a.validation = pathValidation{state: PathValidating, interval: time.Second}
	if err := f.server.queueChallengeOnPath(1); err != nil {
		t.Fatal(err)
	}
	for range 8 {
		if len(f.a.validation.probes) > 0 {
			break
		}
		if _, _, err := f.server.nextMultipathPacket(f.now); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.a.validation.probes) == 0 || f.a.validation.probes[0].tuple.remote != f.newer {
		t.Fatal("challenge not recorded on the provisional tuple", f.a.validation.probes)
	}
	f.send(f.newer, wire.PathResponseFrame{Data: f.a.validation.probes[0].token})
	if !f.a.budget.Validated() {
		t.Fatal("the provisional tuple's proof didn't lift its limit")
	}
}
