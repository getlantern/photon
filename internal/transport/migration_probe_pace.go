package transport

import (
	"math"
	"time"
)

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
	// step is the time per packet next was worked out with.
	step time.Duration
}

const (
	probePaceBurst = 10
	// minProbePaceRTT keeps a very short round trip from lifting the limit.
	minProbePaceRTT = 10 * time.Millisecond
)

func probePaceStep(rtt time.Duration) time.Duration {
	return max(rtt, minProbePaceRTT) / probePaceBurst
}

// reprice restates what is still owed at now for the path's smoothed RTT, and
// returns the time per packet. The debt is a count of packets: were it left as
// time, a longer round trip, such as a reset to the initial one when the peer
// moves, would make it fewer packets and give a spent burst back.
func (p *probePace) reprice(now time.Time, rtt time.Duration) time.Duration {
	step := probePaceStep(rtt)
	if p.step != step && p.next.After(now) {
		packets := float64(p.next.Sub(now)) / float64(p.step)
		p.next = now.Add(time.Duration(math.Ceil(packets * float64(step))))
	}
	p.step = step
	return step
}

// delay is how long the next packet must wait at now, given the path's
// smoothed RTT.
func (p *probePace) delay(now time.Time, rtt time.Duration) time.Duration {
	step := p.reprice(now, rtt)
	if !p.next.After(now) {
		return 0 // nothing sent yet, perhaps: the zero time is too far off to subtract
	}
	return max(p.next.Sub(now)-(probePaceBurst-1)*step, 0)
}

func (p *probePace) sent(now time.Time, rtt time.Duration) {
	step := p.reprice(now, rtt)
	if p.next.Before(now) {
		p.next = now
	}
	p.next = p.next.Add(step)
}
