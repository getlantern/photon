package transport

import (
	"github.com/getlantern/photon/internal/wire"
	"time"
)

// Candidate challenges are answered on the candidate's tuple before its packet
// is recorded. Keep their replay history separate, and retain it across
// binding commits, so a replayed packet never answers its challenge twice.
func (a *pathApplication) recordCandidateChallenges(pn uint64, frames []wire.Frame, now time.Time) (bool, error) {
	hasChallenge := false
	for _, f := range frames {
		if _, ok := f.(wire.PathChallengeFrame); ok {
			hasChallenge = true
			break
		}
	}
	if !hasChallenge {
		return false, nil
	}
	if receivedPacketNumber(a.space.received, pn) {
		return false, nil
	}
	if a.candidateChallenges == nil {
		a.candidateChallenges, _ = NewReceived(64)
	}
	receipt, err := a.candidateChallenges.Record(pn, now)
	return receipt == NewPacket, err
}

func receivedPacketNumber(r *Received, pn uint64) bool {
	if r == nil {
		return false
	}
	if pn < r.floor {
		return true
	}
	for _, interval := range r.ranges {
		if pn >= interval.Smallest && pn <= interval.Largest {
			return true
		}
	}
	return false
}
