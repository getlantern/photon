package transport

import "github.com/getlantern/photon/internal/wire"

// A network can stop carrying packets without any error: a weak signal, or a
// router that lost its uplink. Its path stays open, and data on it would wait
// for a probe to be answered however well another path works. So once a path
// is silent and another isn't, the other gets everything the silent one was
// carrying, and all new output. The silent path sends only its own probes,
// which carry no data, and is used again once one is answered.

// silentPTOs is how many PTOs in a row go unanswered before a path is silent.
// One can follow an ordinary loss or a delayed ACK.
const silentPTOs = 2

func (a *pathApplication) silent() bool { return a.timer.Backoff() >= silentPTOs }

// avoided reports whether app is silent and another path could carry its
// data. With every path silent, all are used as if none were.
func (c *Conn) avoided(app *pathApplication) bool {
	if !app.silent() {
		return false
	}
	id, ok := c.applicationEnqueuePath()
	return ok && !c.multipath.path(id).application.silent()
}

// rescueSilentPath queues what path id was carrying on the path new data goes
// to, if id is avoided. Its packets stay in flight, and an ACK of either copy
// completes the data.
func (c *Conn) rescueSilentPath(id uint64) {
	app := c.multipath.path(id).application
	if app == nil || c.multipath.abandonment(id) != nil || !c.avoided(app) {
		return
	}
	dest, _ := c.applicationEnqueuePath()
	target := c.multipath.path(dest).application.space
	kept := app.space.queue[:0]
	for _, item := range app.space.queue {
		if item.acked || !c.borrowable(item, dest) && !movableControl(item.frame) {
			kept = append(kept, item)
			continue
		}
		target.appendQueue(item)
	}
	clear(app.space.queue[len(kept):])
	app.space.queue = kept
	app.space.uniformTail = nil
	for pn, item := range app.space.sent.all() {
		if _, lost := app.space.untracked[pn]; lost {
			continue // queued again when it was lost
		}
		visitSendLeaves(item, func(part *sendItem) bool {
			_, data := part.frame.(wire.StreamFrame)
			if !part.acked && !part.queued && !part.reinjected && (data || movableControl(part.frame)) {
				part.queued, part.reinjected = true, true
				target.appendQueue(part)
			}
			return false
		})
	}
}

// rescueSilentPaths does so for every silent path: once a path answers again,
// and when the loss of one copy leaves the other on its own.
func (c *Conn) rescueSilentPaths() {
	for id, state := range c.multipath.all() {
		if state.application != nil && state.application.silent() {
			c.rescueSilentPath(id)
		}
	}
}

// movableControl reports whether a control frame means the same on any path.
func movableControl(frame wire.Frame) bool {
	switch frame.(type) {
	case wire.StreamFrame, wire.DatagramFrame, wire.PingFrame, wire.PathChallengeFrame, wire.PathResponseFrame:
		return false
	}
	return true
}
