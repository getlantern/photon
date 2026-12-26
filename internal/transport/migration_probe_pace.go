package transport

import "time"

// probePace limits what a path sends because of the peer's migration probes:
// the PATH_RESPONSEs answering its challenges, and the first PATH_CHALLENGE to
// each address it moves to. Those pass by the path's window and pacer
// (sealMigrationProbe), so without a limit of their own a peer could have them
// sent as fast as it asks, or moves. The limit is what a new path may start
// with: probePaceBurst packets at once, and as many per round trip after that.
type probePace struct {
	// next is when the packets sent so far would have ended had each
	// waited its turn; it runs ahead of the clock by the burst in use.
	next time.Time
}

const (
	probePaceBurst = 10
	// minProbePaceRTT keeps a very short round trip from lifting the limit.
	minProbePaceRTT = 10 * time.Millisecond
)

func probePaceStep(rtt time.Duration) time.Duration {
	return max(rtt, minProbePaceRTT) / probePaceBurst
}

// delay is how long the next packet must wait at now, given the path's
// smoothed RTT.
func (p *probePace) delay(now time.Time, rtt time.Duration) time.Duration {
	if !p.next.After(now) {
		return 0 // nothing sent yet, perhaps: the zero time is too far off to subtract
	}
	return max(p.next.Sub(now)-(probePaceBurst-1)*probePaceStep(rtt), 0)
}

func (p *probePace) sent(now time.Time, rtt time.Duration) {
	if p.next.Before(now) {
		p.next = now
	}
	p.next = p.next.Add(probePaceStep(rtt))
}
