package transport

import "testing"

// usableBefore is usable as it was before its fast path, for comparison.
func usableBefore(s *pathCIDState) bool {
	if _, id := s.sendingID(); len(id.cid) != 0 {
		return true
	}
	if s.application == nil {
		return false
	}
	if m := s.application.migration; m == nil || m.provisional == nil || !m.provisional.freshCID {
		return false
	}
	if len(s.peer.active[s.peer.current].cid) != 0 {
		return true
	}
	for _, id := range s.peer.active {
		if id.reservation == nil && !id.used && len(id.cid) != 0 {
			return true
		}
	}
	return false
}

// usable answers as before in every state, the fast path's (no provisional
// fresh-CID move, a cached or stale current ID, with or without a CID) and
// the rest.
func TestUsableMatchesSendingID(t *testing.T) {
	for _, application := range []bool{false, true} {
		for _, move := range []string{"none", "selection", "provisional", "fresh", "fresh-reserved", "fresh-unsequenced", "fresh-committed"} {
			for _, current := range []bool{false, true} {
				for _, spare := range []bool{false, true} {
					for _, warm := range []bool{false, true} {
						peer := &peerIDs{active: map[uint64]peerID{}, current: 1}
						if current {
							peer.active[1] = peerID{cid: []byte{1, 2, 3, 4}}
						} else {
							peer.active[1] = peerID{}
						}
						if spare {
							peer.active[2] = peerID{cid: []byte{5, 6, 7, 8}}
						}
						if warm {
							peer.currentID()
						}
						s := &pathCIDState{peer: peer}
						if application {
							s.application = &pathApplication{}
							switch move {
							case "selection":
								s.application.migration = &migrationSelection{}
							case "provisional", "fresh", "fresh-reserved", "fresh-unsequenced", "fresh-committed":
								candidate := &migrationCandidate{freshCID: move != "provisional", hasPeerSequence: move != "fresh-unsequenced", peerSequence: 2}
								if move == "fresh-committed" {
									candidate.peerSequence = 1
								}
								if move == "fresh-reserved" && spare {
									id := peer.active[2]
									id.reservation = candidate
									peer.active[2] = id
								}
								s.application.migration = &migrationSelection{provisional: candidate}
							}
						}
						if got, want := s.usable(), usableBefore(s); got != want {
							t.Errorf("application %v move %s current %v spare %v warm %v: usable %v, before %v", application, move, current, spare, warm, got, want)
						}
					}
				}
			}
		}
	}
}

// A warm cached ID goes stale when the active set or the current sequence
// changes: usable must see the change, not the cached ID.
func TestUsableAfterCachedIDChanges(t *testing.T) {
	for _, current := range []bool{false, true} {
		cid := func(present bool) peerID {
			if present {
				return peerID{cid: []byte{1, 2, 3, 4}}
			}
			return peerID{}
		}
		t.Run("setActive", func(t *testing.T) {
			peer := &peerIDs{active: map[uint64]peerID{1: cid(current)}, current: 1}
			s := &pathCIDState{peer: peer}
			if s.usable() != current {
				t.Fatal("before", current)
			}
			peer.setActive(1, cid(!current))
			if s.usable() != !current {
				t.Fatal("cached ID survived setActive")
			}
		})
		t.Run("current", func(t *testing.T) {
			peer := &peerIDs{active: map[uint64]peerID{1: cid(current), 2: cid(!current)}, current: 1}
			s := &pathCIDState{peer: peer}
			if s.usable() != current {
				t.Fatal("before", current)
			}
			peer.current = 2
			if s.usable() != !current {
				t.Fatal("cached ID survived a change of current")
			}
		})
	}
}
