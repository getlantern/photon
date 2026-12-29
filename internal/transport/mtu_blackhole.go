package transport

import (
	"github.com/getlantern/photon/internal/recovery"
	"time"
)

// This conservative heuristic is not proof of an MTU failure. It requires
// three ordinary large-packet losses and a later acknowledged small packet.
// Congestion control still processes all ordinary losses normally.
//
// Congestion alone can satisfy it: a burst lost at a transfer's tail, then a
// small request acknowledged. Falling back on it held such connections at
// 1200 bytes for ten minutes. So the heuristic only raises a suspicion, which
// up to mtuProbeAttempts probes at the current size then test (RFC 8899
// section 4.3 confirms a black hole with a probe). Any large packet
// acknowledged, a probe included, clears it; all the probes lost confirm it.
type mtuBlackholeState struct {
	floor                  uint64
	losses                 uint8
	lastLost, lastSmallACK uint64
	haveSmallACK           bool
	// confirming: a suspected black hole awaits its probes. confirmLost of
	// them are lost; probe is the one outstanding, if probing. probes holds
	// every one sent, so a late ACK for one already declared lost still
	// clears the suspicion (receiveACK checks them, as it does the search's).
	confirming, probing bool
	confirmLost, sent   uint8
	probe               uint64
	probes              [mtuProbeAttempts]uint64
}

func (a *pathApplication) observeMTUBlackhole(acked, lost []recovery.Packet, now time.Time) bool {
	m := a.mtu
	if m == nil || m.confirmed <= minimumQUICMTU {
		return false
	}
	b := &a.mtuBlackhole
	// A newer successful large packet invalidates older failure evidence,
	// irrespective of ACK range order or which callback reported the loss.
	for i := range acked {
		p := &acked[i]
		if (!p.MTUProbe || p.Bytes >= m.confirmed) && p.AckEliciting && p.Bytes > minimumQUICMTU && p.Number >= b.floor {
			*b = mtuBlackholeState{floor: p.Number + 1}
		}
	}
	for i := range acked {
		p := &acked[i]
		if !p.MTUProbe && p.AckEliciting && p.Bytes <= minimumQUICMTU && p.Number >= b.floor && (!b.haveSmallACK || p.Number > b.lastSmallACK) {
			b.lastSmallACK, b.haveSmallACK = p.Number, true
		}
	}
	for _, p := range lost {
		if b.probing && p.MTUProbe && p.Number == b.probe {
			b.probing = false
			b.confirmLost++
			continue
		}
		if p.MTUProbe || !p.AckEliciting || p.Bytes <= minimumQUICMTU || p.Bytes > m.confirmed || p.Number < b.floor {
			continue
		}
		if b.losses < 3 {
			b.losses++
		}
		b.lastLost = max(b.lastLost, p.Number)
	}
	if b.confirming {
		if b.confirmLost < mtuProbeAttempts {
			return false
		}
	} else {
		if b.losses < 3 || !b.haveSmallACK || b.lastSmallACK <= b.lastLost {
			return false
		}
		b.confirming = true
		return false
	}
	a.resetMTU()
	a.mtuNeedsValidation = true
	// Hold at the baseline before reopening upward discovery. Old probe ACKs
	// cannot restore the prior size because reset discarded their identities.
	m.upper = minimumQUICMTU
	a.updateMTURaise(now)
	return true
}

// blackholeProbeDue reports whether a suspected black hole needs its next
// confirmation probe, at the current size.
func (a *pathApplication) blackholeProbeDue() (int, bool) {
	b := &a.mtuBlackhole
	if a.mtu == nil || !b.confirming || b.probing || b.sent == mtuProbeAttempts {
		return 0, false
	}
	return a.mtu.confirmed, true
}

// sentBlackholeProbe records a confirmation probe committed as number.
func (a *pathApplication) sentBlackholeProbe(number uint64) {
	b := &a.mtuBlackhole
	b.probing, b.probe = true, number
	b.probes[b.sent] = number
	b.sent++
}

// withdrawMTUProbe takes back a probe of either kind whose packet never left or
// is no longer tracked, so another can go: neither an ACK nor a loss will settle
// it.
func (a *pathApplication) withdrawMTUProbe(number uint64) {
	if b := &a.mtuBlackhole; b.probing && b.probe == number {
		b.probing = false
		b.sent--
		b.probes[b.sent] = 0
	} else if a.mtu != nil {
		a.mtu.withdrawn(number)
	}
}

// blackholeProbeAcknowledged clears a suspicion when ack covers any
// confirmation probe sent for it, including one declared lost already.
func (a *pathApplication) blackholeProbeAcknowledged(acknowledges func(uint64) bool) {
	b := &a.mtuBlackhole
	if !b.confirming {
		return
	}
	for _, n := range b.probes[:b.sent] {
		if acknowledges(n) {
			*b = mtuBlackholeState{floor: max(b.floor, n+1)}
			return
		}
	}
}
