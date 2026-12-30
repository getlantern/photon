package recovery

import "time"

// TimerState supplies connection facts that packet recovery cannot infer.
// PeerValidated means the peer has validated our address: always true on a
// server, and true on a client after a Handshake ACK or handshake confirmation.
type TimerState struct {
	PeerValidated, HandshakeKeys, Confirmed, AmplificationBlocked bool
	MaxACKDelay                                                   time.Duration
	// InitialBlocked means that the address has credit for some probe, but not
	// for an Initial, whose PTO then waits for more.
	InitialBlocked bool
	// CutOff means that none of the connection's paths is answering, this
	// timer's own included. It matters only once the handshake is confirmed.
	CutOff bool
	// Beside means that this timer's path isn't answering but another of the
	// connection's paths is.
	Beside bool
}

// Timer implements the single RFC 9002 loss/PTO timer. The owner calls Arm
// after send, ACK, key discard, or changes to address validation/send credit.
// Merely reading Deadline must not restart an anti-deadlock timer.
type Timer struct {
	at           time.Time
	space        Space
	loss         bool
	antiDeadlock bool
	backoff      uint32
	// held marks at as sooner than backoff asks for (period), and heldPTOs
	// counts such PTOs since the last progress.
	held     bool
	heldPTOs uint8
}

// A network that went away can return at any moment, and only a probe finds
// out. Doubling alone leaves one as far off as the outage has lasted, so a
// connection cut off for 11 seconds could take 10 more to resume, and one cut
// off for 20 reach its idle timeout first. So while a connection is cut off, up
// to maxHeldPTOs of a path's PTOs are held to maxSilentPTO, about a minute's
// worth, before the period doubles on from where it was.
//
// A dead path beside a live one is less urgent, as the live one carries the
// connection, but would otherwise go unused for as long again as it was dead.
// Its PTOs are held to MaxBesidePTO, however many there are.
//
// RFC 9002 section 6.2.1 has every PTO double the period. This departs from it
// by about six more probes in 30 seconds on a 50 ms path, and beside a live
// path by four a minute. A period of up to
// slowPTOs base PTOs still doubles, so that a slow path backs off as usual.
const (
	maxSilentPTO = 3 * time.Second
	MaxBesidePTO = 15 * time.Second
	maxHeldPTOs  = 20
	slowPTOs     = 4
)

// period is how long after the space's last ack-eliciting packet its PTO is,
// and whether that is held to less than the backoff asks for.
func (t *Timer) period(rtt *RTT, space Space, state TimerState) (period time.Duration, held bool) {
	application := space == Application
	period = rtt.PTO(application, state.Confirmed, state.MaxACKDelay, t.backoff)
	limit := MaxBesidePTO
	if !state.Beside {
		limit = maxSilentPTO
	}
	if !application || !state.Beside && (!state.CutOff || t.heldPTOs == maxHeldPTOs) || period <= limit {
		return period, false
	}
	limit = max(limit, multiply(rtt.PTO(true, state.Confirmed, state.MaxACKDelay, 0), slowPTOs))
	return min(period, limit), limit < period
}

type Timeout struct {
	Space Space
	Lost  []Packet
	// Probe requests one ack-eliciting packet, using new or outstanding data,
	// or PING if neither is available. PTO does not declare outstanding data lost.
	Probe bool
}

func (t *Timer) Deadline() time.Time { return t.at }
func (t *Timer) Backoff() uint32     { return t.backoff }

// Progress resets exponential backoff only for a newly acknowledged packet
// once peer address validation is known. Duplicate ACKs are not progress.
func (t *Timer) Progress(events Events, peerValidated bool) {
	if peerValidated && len(events.Acked) > 0 {
		t.backoff, t.heldPTOs = 0, 0
	}
}

// DiscardKeys resets the timer and backoff at an encryption-level retirement.
// The caller then invokes Arm with the remaining packet spaces.
func (t *Timer) DiscardKeys() { t.at = time.Time{}; t.backoff, t.heldPTOs = 0, 0 }

// EndOutage gives the next outage its own held PTOs.
func (t *Timer) EndOutage() { t.heldPTOs = 0 }

func (t *Timer) Arm(r *Sent, now time.Time, state TimerState) {
	oldAt, oldSpace, oldAnti := t.at, t.space, t.antiDeadlock
	t.at = time.Time{}
	t.loss = false
	t.antiDeadlock = false
	t.held = false
	if !state.CutOff {
		t.heldPTOs = 0 // the next outage has its own
	}
	if at, space, ok := r.LossTime(); ok {
		t.at, t.space, t.loss = at, space, true
		return
	}
	if state.AmplificationBlocked {
		return
	}
	anyEliciting := false
	for i := range r.spaces {
		s := &r.spaces[i]
		if s.eliciting == 0 {
			continue
		}
		if Space(i) == Initial && state.InitialBlocked {
			continue
		}
		if Space(i) == Application && !state.Confirmed {
			continue // no PTO of its own, so it mustn't stop the one below
		}
		anyEliciting = true
		period, held := t.period(&r.RTT, Space(i), state)
		at := s.lastEliciting.Add(period)
		if t.at.IsZero() || at.Before(t.at) {
			t.at, t.space, t.held = at, Space(i), held
		}
	}
	if !anyEliciting && !state.PeerValidated {
		t.antiDeadlock = true
		t.space = Initial
		if state.HandshakeKeys {
			t.space = Handshake
		}
		t.at = now.Add(r.RTT.PTO(false, false, 0, t.backoff))
		// Re-evaluating unchanged state (for example after an unrelated
		// datagram) must not postpone the client's anti-deadlock probe.
		if oldAnti && oldSpace == t.space && !oldAt.IsZero() && oldAt.Before(t.at) {
			t.at = oldAt
		}
	}
}

// Expire consumes a due timer exactly once. The owner sends requested probes
// before rearming, so the new deadline uses the actual probe transmission time.
func (t *Timer) Expire(r *Sent, now time.Time) (Timeout, bool) {
	if t.at.IsZero() || now.Before(t.at) {
		return Timeout{}, false
	}
	t.at = time.Time{}
	event := Timeout{Space: t.space}
	if t.loss {
		event.Lost = r.DetectLoss(t.space, now)
	} else {
		event.Probe = true
		if t.held {
			t.heldPTOs++
		} else if t.backoff < 63 {
			t.backoff++
		}
	}
	return event, true
}
