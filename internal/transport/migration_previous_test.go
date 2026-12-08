package transport

import (
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// After committing a peer rebinding, the server challenges the tuple the
// peer left (RFC 9000 §9.3.3), with a full-size probe the old tuple's
// validation lets it send. A response on any path ends the probe; without
// one it ends after three PTOs. Neither moves the connection.
func TestRebindingChallengesPreviousPath(t *testing.T) {
	for _, mode := range []string{"answer", "answer-old", "expire", "fresh"} {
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
			raw := sealPathPayload(t, client.writeKeys(applicationSpace), state.peer.active[state.peer.current].cid, 1, pn, payload)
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
			continue
		}
		oldChallenge := probe(old)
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
