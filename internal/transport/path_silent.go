package transport

import "github.com/getlantern/photon/internal/wire"

// A network can stop carrying packets without any error: a weak signal, or a
// router that lost its uplink. Its path stays open, and data on it would wait
// for a probe to be answered however well another path works. So once a path
// is silent and another isn't, the other gets everything the silent one was
// carrying, and all new output. The silent path's PTO probes are then PINGs.
// It still sends what belongs to it alone, such as path validation, and ACKs
// of what comes in on it. Any new acknowledgment on it brings it back.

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

// rescueSilentPaths queues what each avoided path was carrying on the path new
// data goes to. A PTO leaving a path silent makes that due, and it stays due
// until every silent path can be avoided: another may answer, or open, later.
func (c *Conn) rescueSilentPaths() {
	p := c.multipath
	p.rescueDue = false
	for id, state := range p.all() {
		app := state.application
		if app == nil || p.abandonment(id) != nil || !app.silent() {
			continue
		}
		if !c.avoided(app) {
			p.rescueDue = true
			continue
		}
		dest, _ := c.applicationEnqueuePath()
		c.rescueSilentPath(app, dest)
	}
}

// rescueSilentPath moves app's output to path dest. Its packets in flight are
// marked as if lost (numberSpace.untracked): a late ACK still completes their
// data, but their loss queues nothing. So one copy alone, the one queued or
// sent elsewhere, has its loss repaired.
func (c *Conn) rescueSilentPath(app *pathApplication, dest uint64) {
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
		if _, done := app.space.untracked[pn]; done {
			continue
		}
		moved := false
		visitSendLeaves(item, func(part *sendItem) bool {
			if _, data := part.frame.(wire.StreamFrame); part.acked || !data && !movableControl(part.frame) {
				return false
			}
			moved = true
			switch {
			case part.queued: // to be sent again already
			case part.reinjected:
				part.reinjected = false // the other copy is now the only one
			default:
				part.queued = true
				target.appendQueue(part)
			}
			return false
		})
		if moved {
			app.space.untrack(pn)
		}
	}
}

// movableControl reports whether a control frame means the same on any path.
func movableControl(frame wire.Frame) bool {
	switch frame.(type) {
	case nil, wire.StreamFrame, wire.DatagramFrame, wire.PingFrame, wire.PathChallengeFrame, wire.PathResponseFrame:
		return false
	}
	return true
}
