package transport

import (
	"cmp"

	"github.com/getlantern/photon/internal/recovery"
)

// applicationEnqueuePath is the path new stream/datagram frames, and lost
// STREAM data, are queued on: the validated path with the lowest smoothed
// RTT, preferring available paths to backups (fasterRTT), and any path to a
// silent one (path_silent.go). Packets are not bound to a path until they are
// built: a slower path borrows queued data when the faster one has no room
// (nextSharedPathData). Binding a write to a slow path at enqueue time would
// leave it waiting there even when the fast path could deliver it first.
func (c *Conn) applicationEnqueuePath() (uint64, bool) {
	p := c.multipath
	if state, ok := p.only(); ok {
		app := state.application
		usable := app != nil && p.abandonment(0) == nil && state.usable() && !app.mtuNeedsValidation
		return 0, usable
	}
	for _, group := range [...]struct{ silent, backup bool }{{false, false}, {false, true}, {true, false}, {true, true}} {
		var best uint64
		var bestRTT *recovery.RTT
		haveBest := false
		for id, state := range p.all() {
			app := state.application
			if app == nil || p.abandonment(id) != nil || state.backup != group.backup || app.silent() != group.silent || !state.usable() {
				continue
			}
			if app.mtuNeedsValidation || id != 0 && app.validation.state != PathValidated {
				continue
			}
			if rtt := &app.sent.RTT; !haveBest || fasterRTT(rtt, bestRTT) < 0 {
				best, bestRTT, haveBest = id, rtt, true
			}
		}
		if haveBest {
			return best, true
		}
	}
	return 0, false
}

// fasterRTT orders paths by smoothed RTT, a path with an RTT sample before
// one without: an unsampled path's estimate is only the initial RTT, which
// can be lower than a real slow path's, and the path may be slower still.
func fasterRTT(a, b *recovery.RTT) int {
	if a.Sampled != b.Sampled {
		if a.Sampled {
			return -1
		}
		return 1
	}
	return cmp.Compare(a.Smoothed, b.Smoothed)
}
