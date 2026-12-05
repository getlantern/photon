package transport

import "time"

// applicationEnqueuePath is the path new stream/datagram frames, and lost
// STREAM data, are queued on: the validated path with the lowest smoothed
// RTT, preferring available paths to backups. A path without an RTT sample
// counts the initial RTT. Packets are not bound to a path until they are
// built: a slower path borrows queued data when the faster one has no room
// (nextSharedPathData). Binding a write to a slow path at enqueue time would
// leave it waiting there even when the fast path could deliver it first.
func (c *Conn) applicationEnqueuePath() (uint64, bool) {
	p := c.multipath
	if state, ok := p.only(); ok {
		app := state.application
		usable := app != nil && p.abandonment(0) == nil && len(state.peer.active[state.peer.current].cid) != 0 && !app.mtuNeedsValidation
		return 0, usable
	}
	for _, backup := range []bool{false, true} {
		var best uint64
		var bestRTT time.Duration
		haveBest := false
		for id, state := range p.all() {
			app := state.application
			if app == nil || p.abandonment(id) != nil || state.backup != backup || len(state.peer.active[state.peer.current].cid) == 0 {
				continue
			}
			if app.mtuNeedsValidation || id != 0 && app.validation.state != PathValidated {
				continue
			}
			if rtt := app.sent.RTT.Smoothed; !haveBest || rtt < bestRTT {
				best, bestRTT, haveBest = id, rtt, true
			}
		}
		if haveBest {
			return best, true
		}
	}
	return 0, false
}
