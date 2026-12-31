package recovery

import (
	"math"
	"time"
)

// Pacer implements a bounded token bucket, at 1.25*cwnd/smoothed_rtt with a
// bucket of min(cwnd, ten datagrams), or at a controller's own rate with a
// bucket of its send quantum (DelayFor). A packet larger than the bucket goes
// once the bucket is full, leaving it in debt, so such a packet is the one
// burst that can exceed the bucket. ACK-only
// packets bypass it; probes can bypass readiness but must still debit their
// bytes. Callers serialize access and commit Sent only after packet handoff.
type Pacer struct {
	last        time.Time
	tokens      float64
	initialized bool
	// waiting is whether the last packet asked about had to wait.
	waiting bool
	// waited is the largest packet that has had to wait since the last one sent.
	waited float64
}

// maxPacerLateness is how much time beyond a packet's wait earns credit, up to
// two buckets' worth.
// A packet that waits goes when a timer fires, commonly a millisecond or more
// late. With credit for the bucket alone the rest of that time is lost: a third
// of the rate at 30 Mbit/s, and as much at 10, where the bucket holds less than
// two packets and the wait for one takes up most of it.
const maxPacerLateness = 2 * time.Millisecond

func (p *Pacer) Delay(now time.Time, window uint64, rtt time.Duration, size int) time.Duration {
	burst := float64(min(window, uint64(12000)))
	rtt = max(rtt, Granularity)
	rate := 1.25 * float64(window) / float64(rtt) // Bytes per nanosecond.
	return p.delay(now, rate, burst, size)
}

// DelayFor paces at the controller's own rate when it sets one, with bursts
// of its send quantum: 1 ms at that rate, between two minimum-size packets
// and 64 KB, which is never more than draft-ietf-ccwg-bbr's quantum.
// Otherwise it paces from the controller's window, as Delay does.
func (p *Pacer) DelayFor(now time.Time, c Controller, rtt time.Duration, size int) time.Duration {
	bps := c.PacingRate()
	if bps == 0 {
		return p.Delay(now, c.Window(), rtt, size)
	}
	rate := float64(bps) / float64(time.Second)
	burst := min(max(rate*float64(time.Millisecond), 2*1200), 64*1024)
	return p.delay(now, rate, burst, size)
}

func (p *Pacer) delay(now time.Time, rate, burst float64, size int) time.Duration {
	if !p.initialized {
		p.tokens = burst
		p.last = now
		p.initialized = true
	}
	// The bucket bounds the burst after an idle time. Time spent waiting for
	// credit isn't idle, so it earns more: what the packet needs, and
	// maxPacerLateness on top, up to two buckets. Credit already
	// earned stays, or a late burst would lose the rest after its first
	// packet, but only what the rate now would earn: BBR's rate before its
	// first RTT sample is far above the one after.
	// It's what the largest packet that waited needs: a check for a smaller one
	// can come between its wait and its send.
	most := max(burst, min(max(float64(size), p.waited), burst)+min(rate*float64(maxPacerLateness), 2*burst))
	p.tokens = min(p.tokens, most)
	if now.After(p.last) {
		if !p.waiting && now.Sub(p.last) > maxPacerLateness {
			p.tokens = min(p.tokens, burst) // idle since, not mid-burst
		}
		limit := burst
		if p.waiting {
			limit = most
		}
		p.tokens = max(p.tokens, min(limit, p.tokens+float64(now.Sub(p.last))*rate))
		p.last = now
	}
	// A packet larger than the bucket needs only a full bucket: the bucket
	// can never hold more, and its debt is repaid at the rate.
	need := min(float64(size), max(burst, 1))
	p.waiting = p.tokens < need
	if !p.waiting {
		return 0
	}
	p.waited = max(p.waited, float64(size))
	if rate <= 0 {
		return maxDuration
	}
	wait := math.Ceil((need - p.tokens) / rate)
	if wait >= float64(maxDuration) {
		return maxDuration
	}
	delay := max(time.Duration(wait), time.Nanosecond)
	if now.Before(p.last) {
		delay = add(delay, p.last.Sub(now))
	}
	return delay
}
func (p *Pacer) Sent(size int) {
	p.tokens -= float64(size)
	p.waited = 0
}
