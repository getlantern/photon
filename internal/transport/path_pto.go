package transport

import (
	"time"

	"github.com/getlantern/photon/internal/recovery"
)

// retentionPTO excludes exponential probe backoff, just as base QUIC's key and
// closing retention calculations do. Prepared CID-only paths have no RTT state.
// Retained abandoned paths still count while delayed packets can be processed.
// This does not change per-path loss/PTO deadlines or congestion control.
func (c *Conn) retentionPTO(application bool, maxDelay time.Duration) time.Duration {
	pto := patientPTO(c.recovery.RTT, application, c.confirmed, maxDelay)
	if c.multipath == nil || !application || !c.confirmed {
		return pto
	}
	var acrossPaths time.Duration
	for _, state := range c.multipath.all() {
		if state.application != nil {
			acrossPaths = max(acrossPaths, patientPTO(state.application.sent.RTT, true, true, maxDelay))
		}
	}
	if acrossPaths > 0 {
		return acrossPaths
	}
	return pto
}

// patientPTO is the base PTO for deciding when to give up or forget. The
// shorter estimate a connection starts from is only for sending again sooner.
// Path zero takes over the connection's estimate, so this applies to paths too.
func patientPTO(rtt recovery.RTT, application, confirmed bool, maxDelay time.Duration) time.Duration {
	if !rtt.Sampled {
		rtt = recovery.NewRTT()
	}
	return rtt.PTO(application, confirmed, maxDelay, 0)
}
