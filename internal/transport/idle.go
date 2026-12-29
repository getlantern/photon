package transport

import (
	"time"
)

type idleActivity struct {
	last             time.Time
	sentSinceReceive bool
	// restarted records that an ack-eliciting packet sent since the last
	// receive has restarted the idle timeout, which only the first may (RFC
	// 9000 §10.1). If that was a detached probe, probeLag is how long after
	// last it went out: the keepalive still counts from last, as no PTO
	// follows a probe.
	restarted bool
	probeLag  time.Duration
}

func (i *idleActivity) received(now time.Time) {
	if i.last.IsZero() || now.After(i.last) {
		i.last = now
	}
	i.sentSinceReceive, i.restarted, i.probeLag = false, false, 0
}
func (i *idleActivity) sent(now time.Time, eliciting bool) {
	if i.last.IsZero() {
		i.last = now
	}
	if eliciting && !i.sentSinceReceive {
		if !i.restarted && now.After(i.last) {
			i.last = now
		}
		i.sentSinceReceive, i.restarted = true, true
	}
}

func (i *idleActivity) probed(now time.Time) {
	if !i.restarted {
		i.restarted, i.probeLag = true, max(now.Sub(i.last), 0)
	}
}
func milliseconds(value uint64) time.Duration {
	if value > uint64(time.Duration(1<<63-1)/time.Millisecond) {
		return time.Duration(1<<63 - 1)
	}
	return time.Duration(value) * time.Millisecond
}
func triple(duration time.Duration) time.Duration {
	if duration > time.Duration(1<<63-1)/3 {
		return time.Duration(1<<63 - 1)
	}
	return 3 * duration
}

// IdleDeadline applies the minimum nonzero negotiated max_idle_timeout and
// RFC 9000's three-base-PTO floor, using the largest retained application-path
// PTO after multipath activation. Reads never move the activity timestamp.
// Before peer parameters arrive, the local advertised timeout applies.
func (c *Conn) IdleDeadline() time.Time {
	if c.err != nil || c.closed || c.idle.last.IsZero() {
		return time.Time{}
	}
	limit := c.config.Parameters.MaxIdleTimeout
	maxDelay := 25 * time.Millisecond
	if c.peerParams != nil {
		peer := c.peerParams.MaxIdleTimeout
		if peer != 0 && (limit == 0 || peer < limit) {
			limit = peer
		}
		maxDelay = time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
	}
	if limit == 0 {
		return time.Time{}
	}
	duration := max(milliseconds(limit), triple(c.retentionPTO(true, maxDelay)))
	return c.idle.last.Add(c.idle.probeLag).Add(duration)
}

// Connection-level event revisions distinguish activity even when clocks match.
// Local write rejection must never roll back an intervening send or receive.
func (c *Conn) receivedIdleActivity(now time.Time) {
	c.idleRevision++
	c.idle.received(now)
}
func (c *Conn) sentIdleActivity(now time.Time, eliciting bool) {
	c.idleRevision++
	c.lastSentAt = now
	if eliciting {
		c.elicitedRevision = c.idleRevision
	}
	c.idle.sent(now, eliciting)
}

// resumeKeepAlive lets the next keepalive go out though an earlier packet is
// unanswered. That doesn't extend the idle timeout, already restarted by it.
func (c *Conn) resumeKeepAlive() {
	if c.idle.sentSinceReceive {
		c.idleRevision++
		c.idle.sentSinceReceive = false
	}
}
func (c *Conn) probedIdleActivity(now time.Time) {
	c.idleRevision++
	c.idle.probed(now)
}

// correctedIdle is the idle activity as of revision, without the refused
// queued writes before it.
type correctedIdle struct {
	activity idleActivity
	revision uint64
}

// settleIdle takes a queued write's idle effect back if it was refused. Writes
// settle in order, with later ones already built on the idle activity of a
// refused one, so each is applied again to what is left without those.
func (c *Conn) settleIdle(e *writeEntry, refused bool) {
	activity, corrected := e.idleBefore, false
	if r := c.idleCorrected; r.revision != 0 && r.revision == e.idleFrom {
		activity, corrected = r.activity, true
	}
	if !refused {
		if !corrected {
			return
		}
		activity.sent(e.sentAt, e.eliciting)
	}
	c.idleCorrected = correctedIdle{}
	if c.idleRevision != e.idleRevision {
		c.idleCorrected = correctedIdle{activity, e.idleRevision}
	}
	c.restoreIdleActivity(activity, e.idleRevision)
}
func (c *Conn) restoreIdleActivity(before idleActivity, revision uint64) {
	if c.idleRevision == revision {
		c.idle = before
		c.idleRevision++
	}
}
