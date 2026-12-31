package transport

import (
	"crypto/rand"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// validateMultipathPath starts validation of an already bound network context.
// Address binding and client-only path initiation must be enforced by the owner.
func (c *Conn) validateMultipathPath(id uint64) error {
	if err := c.check(); err != nil {
		return err
	}
	if c.multipath == nil || !c.confirmed {
		return ErrHandshakeUnconfirmed
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return errNoPathForControl
	}
	app := state.application
	if app.validation.state == PathValidating {
		return nil
	}
	delay := time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
	old := *app.validation
	*app.validation = pathValidation{state: PathValidating, interval: patientPTO(app.sent.RTT, true, true, delay), again: old.state == PathValidated}
	if err := c.queueChallengeOnPath(id); err != nil {
		*app.validation = old
		return err
	}
	return nil
}

func (c *Conn) queueChallengeOnPath(id uint64) error {
	var token [8]byte
	if _, err := rand.Read(token[:]); err != nil {
		return err
	}
	app := c.multipath.path(id).application
	if app.mtuNeedsValidation {
		app.mtuChallenge = &wire.PathChallengeFrame{Data: token}
	} else if err := c.queueFrameOnPath(id, wire.PathChallengeFrame{Data: token}); err != nil {
		return err
	}
	v := app.validation
	v.pending = true
	v.next = time.Time{}
	return nil
}

func (c *Conn) retireChallengesOnPath(id uint64) {
	app := c.multipath.path(id).application
	app.mtuChallenge = nil
	for _, item := range app.space.queue {
		if _, ok := item.frame.(wire.PathChallengeFrame); ok && !item.acked {
			item.acked = true
			c.unqueue(item.bytes)
		}
	}
}

func (c *Conn) expireValidationOnPath(id uint64, now time.Time) error {
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return nil
	}
	v := state.application.validation
	if v.state != PathValidating {
		return nil
	}
	if !v.expires.IsZero() && !now.Before(v.expires) {
		c.retireChallengesOnPath(id)
		if c.renewSizeCheck(id, state.application, now) {
			return c.queueChallengeOnPath(id)
		}
		*v = pathValidation{state: PathValidationFailed}
		return nil // Owner must abandon a newly initiated path after failure.
	}
	if !v.pending && !v.next.IsZero() && !now.Before(v.next) {
		return c.queueChallengeOnPath(id)
	}
	return nil
}

// maxSizeCheckInterval bounds the time between the challenges of a renewed size
// check, and so how long a path that works again waits to be noticed. It is
// what recovery holds the PTO to when nothing answers.
const maxSizeCheckInterval = 3 * time.Second

// renewSizeCheck starts another round of challenges, further apart, for an
// established path whose packet size fell back to the minimum and whose last
// round went unanswered. It reports false if the path should be given up.
//
// A fading radio link loses large packets first, which looks like a black hole,
// and can then lose every challenge of a round. With no other path answering,
// giving up would close a connection the link could soon carry again. RFC 9000
// §14.2 has an endpoint send only such probes on a path that doesn't carry 1200
// bytes, and lets it end the connection, but doesn't ask for that.
//
// While nothing comes in, the idle timeout decides how long that lasts. Small
// packets from the peer would put it off for ever on a path that never carries
// large ones, so sizeCheckLimit of rounds that brought some gives the path up.
func (c *Conn) renewSizeCheck(id uint64, app *pathApplication, now time.Time) bool {
	v := app.validation
	if !app.mtuNeedsValidation || !app.established(id) {
		return false
	}
	if _, ok := c.answeringPath(); ok {
		return false
	}
	since, began := v.since, v.renewedAt
	if began.IsZero() {
		began = v.since
	}
	if !c.heardForSizeCheck(app, began) {
		since = since.Add(now.Sub(began)) // nothing came in during this round
	}
	if now.Sub(since) >= sizeCheckLimit {
		return false
	}
	interval := min(2*min(v.interval, maxSizeCheckInterval), maxSizeCheckInterval)
	// The large ones sent before can still be answered: a round trip may be
	// longer than a round.
	last := len(v.probes) - 1
	earlier := slices.DeleteFunc(append(v.earlier, v.probes[:last]...), func(p pathProbe) bool { return !p.expanded || now.Sub(p.sentAt) >= sizeCheckLimit })
	// The round ends even if the path can't send another challenge, so that
	// the limit holds then too.
	*v = pathValidation{state: PathValidating, probes: v.probes[last:], earlier: earlier, interval: interval, expires: now.Add(triple(interval)), since: since, renewedAt: now, again: v.again}
	return true
}

// heardForSizeCheck reports whether a packet since began counts towards the
// limit of app's size check. One on another path whose own check is running
// counts towards that one's only. Any other does, as it puts off the idle
// timeout.
func (c *Conn) heardForSizeCheck(app *pathApplication, began time.Time) bool {
	for id, state := range c.multipath.all() {
		other := state.application
		if other == nil || !other.heard.After(began) {
			continue
		}
		v := other.validation
		running := other.mtuNeedsValidation && v.state == PathValidating && !v.expires.IsZero()
		if other == app || !running || c.multipath.abandonment(id) != nil {
			return true
		}
	}
	return false
}

// sizeCheckOvertaken reports whether another path answers beside a renewed size
// check, whose data needn't then wait for the round to end.
func (c *Conn) sizeCheckOvertaken(v *pathValidation) bool {
	if v.state != PathValidating || v.renewedAt.IsZero() {
		return false
	}
	_, ok := c.answeringPath()
	return ok
}

// established reports whether path id has been proven to reach the peer, even
// if it is being checked again.
func (a *pathApplication) established(id uint64) bool {
	return id == 0 || a.validation.state == PathValidated || a.validation.state == PathValidating && a.validation.again
}

// sizeCheckLimit is how long a path that brings packets, but doesn't carry 1200
// bytes, is checked before it is given up.
const sizeCheckLimit = 30 * time.Second

func (c *Conn) handlePathResponseOnPath(id uint64, f wire.PathResponseFrame, now time.Time) error {
	if err := c.expireValidationOnPath(id, now); err != nil {
		return err
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return nil
	}
	app := state.application
	probe, matched := app.validation.matchProbe(f, now)
	if !matched {
		return nil
	}
	app.provenBudget(probe.tuple).Validate()
	expanded := probe.expanded
	c.retireChallengesOnPath(id)
	if expanded {
		app.mtuNeedsValidation = false
		*app.validation = pathValidation{state: PathValidated}
		if id != 0 {
			// A second RTT sample, the first being unreliable (recovery.RTT.Rank):
			// the path may get no data to take one from until it ranks faster.
			// Uncharged, so that a full send buffer can't prevent it.
			app.space.appendQueue(&sendItem{frame: wire.PingFrame{}, queued: true})
		}
		return nil
	}
	*app.validation = pathValidation{state: PathValidating, interval: app.validation.interval, again: app.validation.again}
	return c.queueChallengeOnPath(id) // Validate the minimum packet size as well.
}

// sendTuple is where the path's packets go now.
func (a *pathApplication) sendTuple() pathTuple {
	if a.network == nil {
		return pathTuple{}
	}
	return *a.network
}

// provenBudget is the budget of the tuple a challenge went to, which its
// answer proves: the one sending uses, the validated tuple's while sending
// is provisional, or a candidate's. A challenge whose tuple wasn't recorded
// went where sending was.
func (a *pathApplication) provenBudget(tuple pathTuple) *Amplification {
	m := a.migration
	if tuple == (pathTuple{}) || tuple == a.sendTuple() || m == nil {
		return a.budget
	}
	if m.provisional != nil && tuple == m.validated {
		return &m.validatedBudget
	}
	if m.candidate != nil && tuple == m.candidate.tuple {
		return &m.candidate.budget
	}
	for _, r := range m.responders {
		if r.tuple == tuple {
			return &r.budget
		}
	}
	return &Amplification{} // proof for a tuple no budget follows
}
