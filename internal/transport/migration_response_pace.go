package transport

import "time"

// responsePace limits the PATH_RESPONSEs a path sends in answer to a
// migration's challenges. Those pass by the path's window and pacer
// (sealMigrationProbe), and each answers a challenge of the peer's, so without
// a limit of their own a peer could have them sent as fast as it asks. The
// limit is what a new path may start with: responsePaceBurst packets at once,
// and as many per round trip after that.
type responsePace struct {
	// next is when the responses sent so far would have ended had each
	// waited its turn; it runs ahead of the clock by the burst in use.
	next time.Time
}

const (
	responsePaceBurst = 10
	// minResponsePaceRTT keeps a very short round trip from lifting the limit.
	minResponsePaceRTT = 10 * time.Millisecond
)

func responsePaceStep(rtt time.Duration) time.Duration {
	return max(rtt, minResponsePaceRTT) / responsePaceBurst
}

// delay is how long the next response must wait at now, given the path's
// smoothed RTT.
func (p *responsePace) delay(now time.Time, rtt time.Duration) time.Duration {
	if !p.next.After(now) {
		return 0 // nothing sent yet, perhaps: the zero time is too far off to subtract
	}
	return max(p.next.Sub(now)-(responsePaceBurst-1)*responsePaceStep(rtt), 0)
}

func (p *responsePace) sent(now time.Time, rtt time.Duration) {
	if p.next.Before(now) {
		p.next = now
	}
	p.next = p.next.Add(responsePaceStep(rtt))
}
