package transport

import (
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

func TestPreferredSelectionRequiresProofAndNomination(t *testing.T) {
	for _, proofFirst := range []bool{false, true} {
		name := "nomination-first"
		if proofFirst {
			name = "proof-first"
		}
		t.Run(name, func(t *testing.T) {
			old := pathTuple{netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.2:4000")}
			next := pathTuple{netip.MustParseAddrPort("192.0.2.3:443"), old.remote}
			m, err := newMigrationSelection(old)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Unix(101, 0)
			candidate, err := m.observePreferredAuthenticated(next, 10, false, 1200, now, time.Second, nil)
			if err != nil || candidate == nil {
				t.Fatal("probing admission", err)
			}
			expires := candidate.validation.expires
			if m.canCommit(candidate) {
				t.Fatal("probe permitted commit")
			}
			// Original-address traffic does not destroy or restart validation.
			if _, err := m.observeAuthenticated(old, 11, true, 1200, now.Add(time.Millisecond), time.Second); err != nil {
				t.Fatal(err)
			}
			if m.candidate != candidate || candidate.validation.expires != expires {
				t.Fatal("original traffic discarded or renewed proof")
			}
			prove := func() {
				t.Helper()
				challenge, ready, err := candidate.challenge(now)
				if err != nil || !ready {
					t.Fatal(err)
				}
				if err := candidate.sent(challenge, 1200, now); err != nil {
					t.Fatal(err)
				}
				if !candidate.response(next, wire.PathResponseFrame{Data: challenge.Data}, now.Add(time.Millisecond)) {
					t.Fatal("proof rejected")
				}
			}
			nominate := func() {
				t.Helper()
				got, err := m.observePreferredAuthenticated(next, 12, true, 1200, now.Add(2*time.Millisecond), time.Second, nil)
				if err != nil || got != candidate {
					t.Fatal("nomination replaced candidate", err)
				}
			}
			if proofFirst {
				prove()
			} else {
				nominate()
			}
			if _, err := m.commit(candidate); err == nil || m.validated != old {
				t.Fatal("committed with only one precondition")
			}
			if proofFirst {
				nominate()
			} else {
				prove()
			}
			if !m.canCommit(candidate) {
				t.Fatal("both conditions did not permit commit")
			}
			// A newer packet on the original tuple revokes nomination, not proof.
			if _, err := m.observeAuthenticated(old, 13, true, 1200, now.Add(3*time.Millisecond), time.Second); err != nil {
				t.Fatal(err)
			}
			if m.candidate != candidate || candidate.validation.state != PathValidated || m.canCommit(candidate) {
				t.Fatal("original traffic mishandled nomination")
			}
			for _, pn := range []uint64{12, 13} {
				if _, err := m.observePreferredAuthenticated(next, pn, true, 1200, now.Add(4*time.Millisecond), time.Second, nil); err != nil {
					t.Fatal(err)
				}
				if m.canCommit(candidate) {
					t.Fatal("stale packet reauthorized commit")
				}
			}
			if _, err := m.observePreferredAuthenticated(next, 14, true, 1200, now.Add(5*time.Millisecond), time.Second, nil); err != nil {
				t.Fatal(err)
			}
			previous, err := m.commit(candidate)
			if err != nil || previous != old || m.validated != next || m.candidate != nil {
				t.Fatal("validated commit", err)
			}
		})
	}
}

func TestPreferredSelectionExpiryAndBound(t *testing.T) {
	old := pathTuple{netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.2:4000")}
	next := pathTuple{netip.MustParseAddrPort("192.0.2.3:443"), old.remote}
	m, _ := newMigrationSelection(old)
	now := time.Unix(101, 0)
	candidate, err := m.observePreferredAuthenticated(next, 10, false, 1200, now, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	other := next
	other.remote = netip.MustParseAddrPort("192.0.2.2:4001")
	if got, err := m.observePreferredAuthenticated(other, 11, false, 1200, now, time.Second, nil); err != nil || got != nil || m.candidate != candidate {
		t.Fatal("competing probe replaced bounded candidate", err)
	}
	deadline := candidate.validation.expires
	if got, err := m.observePreferredAuthenticated(next, 10, false, 1200, deadline, time.Second, nil); err != nil || got != nil || m.candidate != nil {
		t.Fatal("replay renewed expired validation", err)
	}
	if m.validated != old {
		t.Fatal("expiry changed fallback")
	}
	got, err := m.observePreferredAuthenticated(next, 12, false, 1200, deadline, time.Second, nil)
	if err != nil || got == nil || got == candidate || m.canCommit(got) {
		t.Fatal("fresh probe admission", err)
	}
}

// A client that moves again before the server has validated its last move, to
// or at the preferred address, takes the slot along with its first newer
// non-probing packet from there, if it had probed from it and was answered.
// Nothing else does.
func TestPreferredSelectionFollowsProbedSwitch(t *testing.T) {
	now := time.Unix(100, 0)
	server, preferred := netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.1:444")
	old := pathTuple{preferred, netip.MustParseAddrPort("192.0.2.2:500")}
	moved := pathTuple{preferred, netip.MustParseAddrPort("192.0.2.3:600")}
	ordinary := pathTuple{server, netip.MustParseAddrPort("192.0.2.2:501")}
	for _, tc := range []struct {
		name          string
		first         pathTuple
		probed, holds bool // moved has a responder, and it holds a live CID
		pn            uint64
		nonProbing    bool
		want          bool
	}{
		{"newest non-probing", old, true, true, 12, true, true},
		{"older", old, true, true, 9, true, false},
		{"replayed", old, true, true, 10, true, false},
		{"probe", old, true, true, 12, false, false},
		{"never probed", old, false, false, 12, true, false},
		{"its CID retired by the peer", old, true, false, 12, true, false},
		{"after an ordinary move", ordinary, true, true, 12, true, true},
		{"older than an ordinary move", ordinary, true, true, 9, true, false},
		{"probe after an ordinary move", ordinary, true, true, 12, false, false},
		{"after an ordinary move, never probed", ordinary, false, false, 12, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := newMigrationSelection(pathTuple{server, old.remote})
			if err != nil {
				t.Fatal(err)
			}
			var first *migrationCandidate
			if tc.first.local == preferred {
				first, err = m.observePreferredAuthenticated(tc.first, 10, true, 1200, now, time.Second, nil)
			} else {
				first, err = m.observeAuthenticated(tc.first, 10, true, 1200, now, time.Second)
			}
			if err != nil || first == nil || m.candidate != first {
				t.Fatal("not nominated", first, err)
			}
			if tc.first.local == preferred {
				// A later probe from the first tuple doesn't bring the peer back.
				if _, err := m.observePreferredAuthenticated(tc.first, 13, false, 1200, now, time.Second, nil); err != nil {
					t.Fatal(err)
				}
			}
			peers := &peerIDs{active: map[uint64]peerID{}}
			if tc.probed {
				r, err := m.responder(moved, true, true, 1200, now, time.Second)
				if err != nil || r == nil {
					t.Fatal("no responder", err)
				}
				r.peerSequence, r.hasPeerSequence = 4, true
				if tc.holds { // or the peer has retired it
					peers.active[4] = peerID{cid: []byte("remote04"), reservation: r}
				}
			}
			got, err := m.observePreferredAuthenticated(moved, tc.pn, tc.nonProbing, 1200, now, time.Second, peers)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.want {
				if got != nil || m.candidate != first {
					t.Fatal("displaced the nominated candidate", got)
				}
				return
			}
			if got == nil || got.tuple != moved || m.candidate != got || !m.candidateNominated {
				t.Fatalf("not followed: %+v", got)
			}
		})
	}
}
