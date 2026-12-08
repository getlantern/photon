package transport

import (
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// After committing a peer rebinding, the server challenges the tuple the
// peer left (RFC 9000 §9.3.3), with a full-size probe the old tuple's
// validation lets it send. A response on any path ends the probe; without
// one it ends after three PTOs. Neither moves the connection.
func TestRebindingChallengesPreviousPath(t *testing.T) {
	for _, mode := range []string{"answer", "answer-old", "expire", "fresh", "cid-change", "cid-change-first"} {
		client, server := sendingPathPair(t, wire.Version1)
		local := netip.MustParseAddrPort("192.0.2.2:443")
		old := netip.MustParseAddrPort("192.0.2.1:444")
		changed := netip.MustParseAddrPort("192.0.2.1:445")
		if err := server.bindPreparedPath(1, local, old); err != nil {
			t.Fatal(err)
		}
		a := server.multipath.paths[1].application
		a.validation.state = PathValidated
		server.config.allowCandidateMigration = true
		now := time.Unix(101, 0)
		pn := uint64(0)
		var dcid []byte // the client's DCID; nil for its current one
		send := func(remote netip.AddrPort, frames ...wire.Frame) {
			t.Helper()
			var payload []byte
			for _, f := range frames {
				var err error
				if payload, err = f.Append(payload); err != nil {
					t.Fatal(err)
				}
			}
			payload = append(payload, make([]byte, 1200-len(payload))...)
			state := client.multipath.paths[1]
			cid := state.peer.active[state.peer.current].cid
			if dcid != nil {
				cid = dcid
			}
			raw := sealPathPayload(t, client.writeKeys(applicationSpace), cid, 1, pn, payload)
			pn++
			if err := server.handleBoundMultipathPacket(raw, local, remote, now); err != nil {
				t.Fatal(err)
			}
			now = now.Add(time.Millisecond)
		}
		probe := func(want netip.AddrPort) wire.PathChallengeFrame {
			t.Helper()
			raw, tuple, err := server.nextMigrationProbe(1, now)
			if err != nil || raw == nil || tuple.remote != want || len(raw) != 1200 {
				t.Fatal("probe", tuple, len(raw), err)
			}
			decoded, err := client.decodeMultipathPacket(raw, now)
			if err != nil || decoded == nil {
				t.Fatal(err)
			}
			challenge, ok := decoded.frames[0].(wire.PathChallengeFrame)
			if !ok {
				t.Fatal("not a challenge", decoded.frames)
			}
			return challenge
		}
		send(old, wire.PingFrame{})
		send(changed, wire.PingFrame{})
		challenge := probe(changed)
		send(changed, wire.PathResponseFrame{Data: challenge.Data}, wire.PingFrame{})
		if a.network.remote != changed {
			t.Fatal("rebinding not committed")
		}
		previous := a.migration.previous
		if previous == nil || previous.tuple.remote != old {
			t.Fatal("no probe of the previous path")
		}
		if deadline := server.multipathPathsDeadline(); deadline.IsZero() || deadline.After(previous.validation.expires) {
			t.Fatal("the probe arms no timer", deadline)
		}
		// On the established CID it holds no reservation, so it has none to
		// yield and keeps probing.
		if a.migration.yieldPrevious(new(migrationCandidate)) || a.migration.previous != previous {
			t.Fatal("a probe holding no CID yielded")
		}
		// Its probes keep the batched fast path off, as a candidate's do.
		if !a.migrating() {
			t.Fatal("previous-path probe not counted as migration work")
		}
		if mode == "fresh" {
			// A probe on its own peer CID keeps that reservation across
			// retries: the retry goes out on the same CID.
			previous.freshCID = true
			first, _, err := server.nextMigrationProbe(1, now)
			if err != nil || first == nil {
				t.Fatal("fresh probe", err)
			}
			now = previous.validation.next
			second, tuple, err := server.nextMigrationProbe(1, now)
			if err != nil || second == nil || tuple.remote != old {
				t.Fatal("fresh probe retry", tuple, err)
			}
			cid := len(client.config.LocalCID)
			if string(first[1:1+cid]) != string(second[1:1+cid]) || string(first[1:1+cid]) == string(client.config.LocalCID) {
				t.Fatal("retry lost the probe's own CID")
			}
			// Between probes, batched sending is back on; the timer turns it
			// off again for the next one.
			if a.migrating() {
				t.Fatal("probe not due, yet counted as migration work")
			}
			if err := server.expireMultipathPaths(previous.validation.next); err != nil {
				t.Fatal(err)
			}
			if !a.migrating() {
				t.Fatal("due probe not counted as migration work")
			}
			// The peer revokes the probe's CID, leaving spares: the last retry
			// goes out on one of them instead of being dropped.
			peers := server.multipath.paths[1].peer
			peers.limit = 4
			floor := previous.peerSequence + 1
			for i, seq := range []uint64{20, 21, 22} {
				retire := uint64(0)
				if i == 2 {
					retire = floor
				}
				f := wire.PathNewConnectionIDFrame{PathID: 1, NewConnectionIDFrame: wire.NewConnectionIDFrame{Sequence: seq, RetirePriorTo: retire, ConnectionID: []byte{'s', 'p', 'a', 'r', 'e', byte(seq), 0, 0}, StatelessResetToken: [16]byte{byte(seq)}}}
				if _, err := server.multipath.receiveNew(f); err != nil {
					t.Fatal(err)
				}
			}
			now = previous.validation.next
			third, tuple, err := server.nextMigrationProbe(1, now)
			if err != nil || third == nil || tuple.remote != old || string(third[1:1+cid]) == string(first[1:1+cid]) {
				t.Fatal("revoked probe CID stopped the retries", tuple, err)
			}
			// Each probe is recorded off-path: neither its loss nor its RTT
			// counts for the path (RFC 9000 §9.4).
			probes := 0
			for _, packet := range a.sent.Abandon(recovery.Application) {
				if packet.OffPath {
					probes++
				}
			}
			if probes != 3 {
				t.Fatal("previous-path probes not recorded off-path", probes)
			}
			continue
		}
		if mode == "cid-change-first" {
			// The established CID changes before the first probe: that probe
			// already takes a CID of its own.
			peers := server.multipath.paths[1].peer
			peers.limit = 4
			for i, seq := range []uint64{20, 21} {
				retire := uint64(0)
				if i == 1 {
					retire = peers.current + 1
				}
				f := wire.PathNewConnectionIDFrame{PathID: 1, NewConnectionIDFrame: wire.NewConnectionIDFrame{Sequence: seq, RetirePriorTo: retire, ConnectionID: []byte{'s', 'p', 'a', 'r', 'e', byte(seq), 0, 0}, StatelessResetToken: [16]byte{byte(seq)}}}
				if _, err := server.multipath.receiveNew(f); err != nil {
					t.Fatal(err)
				}
			}
			current := peers.active[peers.current].cid
			raw, tuple, err := server.nextMigrationProbe(1, now)
			if err != nil || raw == nil || tuple.remote != old || string(raw[1:1+len(current)]) == string(current) {
				t.Fatal("first probe sent the new established CID to the old tuple", tuple, err)
			}
			continue
		}
		// The path's window and pacer neither gate nor count the probe: it
		// goes out with the window full, and adds nothing to the flight.
		flight := a.sent.BytesInFlight
		window := a.congestion.Window()
		a.sent.BytesInFlight = max(flight, window)
		a.pacer.Sent(1 << 20)
		paced := a.pacer.DelayFor(now, a.congestion, a.sent.RTT.Smoothed, 1200)
		if paced <= 0 {
			t.Fatal("pacer not in debt", paced)
		}
		oldChallenge := probe(old)
		if a.sent.BytesInFlight != max(flight, window) {
			t.Fatal("previous-path probe counted in the path's flight")
		}
		if got := a.pacer.DelayFor(now, a.congestion, a.sent.RTT.Smoothed, 1200); got != paced {
			t.Fatal("previous-path probe debited the path's pacer", paced, got)
		}
		a.sent.BytesInFlight = flight
		*a.pacer = recovery.Pacer{}
		if mode == "cid-change" {
			// The established CID changes between probes. The next probe
			// to the old tuple takes a CID of its own rather than send the
			// new established one to a second address (RFC 9000 §9.5).
			peers := server.multipath.paths[1].peer
			peers.limit = 4
			for i, seq := range []uint64{20, 21} {
				retire := uint64(0)
				if i == 1 {
					retire = peers.current + 1
				}
				f := wire.PathNewConnectionIDFrame{PathID: 1, NewConnectionIDFrame: wire.NewConnectionIDFrame{Sequence: seq, RetirePriorTo: retire, ConnectionID: []byte{'s', 'p', 'a', 'r', 'e', byte(seq), 0, 0}, StatelessResetToken: [16]byte{byte(seq)}}}
				if _, err := server.multipath.receiveNew(f); err != nil {
					t.Fatal(err)
				}
			}
			current := peers.active[peers.current].cid
			now = previous.validation.next
			raw, tuple, err := server.nextMigrationProbe(1, now)
			if err != nil || raw == nil || tuple.remote != old {
				t.Fatal("probe after CID change", tuple, err)
			}
			if string(raw[1:1+len(current)]) == string(current) {
				t.Fatal("probe sent the new established CID to the old tuple")
			}
			// The probe now holds the only spare peer CID. A move to a third
			// tuple on a fresh CID needs one to answer on, and the probe
			// yields it.
			var fresh []byte
			local := server.multipath.paths[1].local
			using := client.multipath.paths[1].peer.active[client.multipath.paths[1].peer.current].cid
			for seq, id := range local.active {
				if _, seen := local.observed[seq]; local.sent[seq] && !seen && string(id.cid) != string(using) {
					fresh = id.cid
				}
			}
			if fresh == nil {
				t.Fatal("no unused server CID for the client to move on")
			}
			server.config.allowFreshCIDMigration = true
			dcid = fresh
			send(netip.MustParseAddrPort("192.0.2.1:446"), wire.PathChallengeFrame{Data: [8]byte{7}}, wire.PingFrame{})
			if a.migration.candidate == nil {
				t.Fatal("no candidate for the fresh-CID move")
			}
			// Responders hold every other spare, as other probes on a peer
			// issuing few CIDs would. (Unowned reservations would just be
			// swept up before the candidate reserves.)
			for len(a.migration.responders) < maxProbeResponders {
				r := &migrationCandidate{respondOnly: true, freshCID: true}
				seq, ok := server.multipath.paths[1].peer.reserveMigrationID(r)
				if !ok {
					break
				}
				r.peerSequence, r.hasPeerSequence = seq, true
				a.migration.responders = append(a.migration.responders, r)
			}
			if _, _, err := server.nextMigrationProbe(1, now); err != nil {
				t.Fatal(err)
			}
			if a.migration.previous != nil {
				t.Fatal("previous-path probe kept its CID from a migration that needed one")
			}
			continue
		}
		if mode == "expire" {
			if err := server.expireMultipathPaths(previous.validation.expires); err != nil {
				t.Fatal(err)
			}
			if a.migration.previous != nil || a.network.remote != changed {
				t.Fatal("unanswered probe outlived its PTOs or moved the connection")
			}
			continue
		}
		// The peer answers on its current path, or on the old one; either
		// validates the old one.
		from := changed
		if mode == "answer-old" {
			from = old
		}
		send(from, wire.PathResponseFrame{Data: oldChallenge.Data})
		if a.migration.previous != nil || a.network.remote != changed {
			t.Fatal("response didn't end the probe, or moved the connection")
		}
		if raw, _, err := server.nextMigrationProbe(1, now); err != nil || raw != nil {
			t.Fatal("probe sent after its response", err)
		}
	}
}
