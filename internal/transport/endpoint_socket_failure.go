package transport

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// shutDown reports whether cause is the endpoint's own shutdown, which closes
// the sockets, or ends a borrowed one's calls with a deadline. The connections
// then end without a failure.
func (e *ServerEndpoint) shutDown(cause error) bool {
	return (errors.Is(cause, net.ErrClosed) || errors.Is(cause, os.ErrDeadlineExceeded)) && e.runtime != nil && e.runtime.stopping()
}

// failLocalSocket runs on the serialized owner after a reader terminates. All
// affected paths are stopped before evacuation, so data cannot move from one
// failed path onto another path backed by the same failed socket.
func (e *ServerEndpoint) failLocalSocket(local netip.AddrPort, cause error) {
	if e.shutDown(cause) {
		return
	}
	local = canonicalPeer(local)
	if e.networks != nil && !e.locals[local] {
		return // An explicit removal may precede its reader's terminal event.
	}
	delete(e.locals, local)
	e.socketsVersion++
	for _, c := range append([]*Conn(nil), e.conns...) {
		owner := e.networks[c]
		if owner == nil {
			// Without address-aware ownership every connection uses the one
			// socket. With it, only a client dialed through a wildcard socket
			// lacks an owner, until its first reply, and it sends on e.local.
			if e.networks == nil || local == e.local {
				c.fail(cause)
				e.Remove(c)
			}
			continue
		}
		if c.multipath == nil {
			if e.socketCovers(local, owner.primary.local) {
				c.fail(cause)
				e.Remove(c)
			}
			continue
		}
		if c.Closing() {
			if c.closing.network != nil && e.socketCovers(local, c.closing.network.local) {
				e.Remove(c)
			}
			continue
		}
		if c.Draining() {
			continue
		}
		if err := e.serviceLocalMigrations(c, time.Now()); err != nil {
			c.fail(err)
			e.Remove(c)
			continue
		}
		// Paths whose own socket went earlier go with the ones on this, so
		// none of them is chosen to carry on.
		var affected []uint64
		found := false
		for id, state := range c.multipath.all() {
			app := state.application
			// Peer-initiated preferred migration can use a different local
			// socket from the established path. Cancel it before scheduling
			// can emit another probe through the failed socket. The normal
			// probe scheduler retires any used reservation, retrying on pressure.
			if app != nil && app.migration != nil && app.migration.candidate != nil && e.socketCovers(local, app.migration.candidate.tuple.local) {
				app.migration.candidate = nil
			}
			if app != nil && app.migration != nil {
				app.migration.responders = slices.DeleteFunc(app.migration.responders, func(r *migrationCandidate) bool { return e.socketCovers(local, r.tuple.local) })
			}
			if c.multipath.abandonment(id) == nil && app != nil && app.network != nil {
				if e.socketCovers(local, app.network.local) {
					found = true
					affected = append(affected, id)
				} else if !e.localSocketAvailable(c, app.network.local) {
					affected = append(affected, id)
				}
			}
		}
		if !found {
			continue
		}
		e.failPaths(c, affected, cause)
	}
}

// failPaths abandons c's affected paths, whose socket or route has failed,
// and moves what they carried to a surviving path. Without one it removes c.
func (e *ServerEndpoint) failPaths(c *Conn, affected []uint64, cause error) {
	if !c.abandonFailedPaths(affected, cause) {
		c.fail(cause)
		e.Remove(c)
		return
	}
	e.sync(c)
}

// abandonFailedPaths abandons the affected paths because of cause. It reports
// false when no usable path is left or a path can't be abandoned; the
// connection can't go on then.
func (c *Conn) abandonFailedPaths(affected []uint64, cause error) bool {
	// All stop first, so none is chosen to carry another's data.
	for _, id := range affected {
		if _, err := c.multipath.stop(id); err != nil {
			return false
		}
	}
	dest, ok := c.survivingPath(^uint64(0))
	if !ok {
		return false
	}
	for _, id := range affected {
		if err := c.queueFrameOnPath(dest, wire.PathAbandonFrame{PathID: id, ErrorCode: wire.PathAbandonUnstable}); err != nil {
			return false
		}
		if _, err := c.multipath.beginAbandon(id); err != nil {
			return false
		}
		if err := c.evacuatePath(id); err != nil {
			return false
		}
	}
	for _, id := range affected {
		c.endPath(id, &PathAbandonedError{ErrorCode: wire.PathAbandonUnstable, Err: cause})
	}
	return true
}

// failOverWrite handles out, whose write failed for good, keeping c if
// another path is usable. A write may be the first to find a socket closed
// or, when an interface goes away, a network unreachable, which reads never
// report. A write to an address no path has validated costs only that address
// (dropUnproven); if it is one path's own address and another's unvalidated
// one, the other goes back to its own before the first fails. It reports false,
// for the caller to end the connection, if the write wasn't on one of its
// connection's paths or no usable path would be left.
func (e *ServerEndpoint) failOverWrite(out *Outbound, cause error, now time.Time) bool {
	c, tuple := out.Conn, pathTuple{out.Local, out.Peer}
	if c.closeToValidated(tuple, true) {
		return true
	}
	if c.multipath == nil || c.closed || c.err != nil || c.Closing() || c.Draining() {
		return false
	}
	if e.shutDown(cause) {
		return true // its paths needn't fail over: Close ends it
	}
	closed := errors.Is(cause, net.ErrClosed)
	_, foreign := e.foreignWriters[c][tuple.local]
	if owner := e.networks[c]; owner != nil && (errors.Is(cause, ErrEndpointClosed) || foreign && (closed || errors.Is(cause, os.ErrDeadlineExceeded))) {
		// The Transport it was to leave through is closing, which may end
		// its last writes with a deadline. The next send pass decides what
		// becomes of the path (retireLostPaths).
		if out.pathPacket {
			c.withdrawUnsent(out.pathID, out.number)
			c.restoreIdleActivity(out.idleBefore, out.idleRevision)
		}
		owner.lostWriter = true
		e.removeForeignWriter(c, tuple.local)
		return true
	}
	if closed {
		if socket := registeredSocket(e.locals, e.v6Only, tuple.local); socket.IsValid() {
			// What the reader is about to report, for every connection on
			// the socket. Its probes and responders go too: a write of
			// theirs would fail next.
			e.failLocalSocket(socket, cause)
			return true
		}
	}
	if e.unproven(c, tuple) {
		if out.pathPacket {
			c.withdrawUnsent(out.pathID, out.number)
			c.restoreIdleActivity(out.idleBefore, out.idleRevision)
		}
		e.dropUnproven(c, tuple, cause, now)
		return true
	}
	found := false
	if moved := c.provisionalOn(tuple); len(moved) != 0 {
		if out.pathPacket && slices.Contains(moved, out.pathID) {
			c.withdrawUnsent(out.pathID, out.number)
			c.restoreIdleActivity(out.idleBefore, out.idleRevision)
		}
		e.dropUnproven(c, tuple, cause, now)
		found = true
	}
	// Paths whose socket is gone go with the failed one, so none of them is
	// chosen to carry on.
	var affected []uint64
	survivor := false
	for id, state := range c.multipath.all() {
		app := state.application
		if app == nil {
			continue
		}
		n := app.network
		if n != nil && *n == tuple {
			found = true
		}
		switch {
		case c.multipath.abandonment(id) != nil:
			// A write already under way when its path was abandoned.
		case n != nil && (*n == tuple || closed && n.local == tuple.local || !e.localSocketAvailable(c, n.local)):
			affected = append(affected, id)
		case state.usable():
			survivor = true
		}
	}
	if !found || !survivor {
		return false
	}
	if len(affected) != 0 {
		e.failPaths(c, affected, cause)
	}
	return true
}

// provisionalOn returns the paths that send to tuple without having validated
// it.
func (c *Conn) provisionalOn(tuple pathTuple) []uint64 {
	var ids []uint64
	for id, state := range c.multipath.all() {
		if app := state.application; app != nil && app.network != nil && *app.network == tuple && c.multipath.abandonment(id) == nil {
			if m := app.migration; m != nil && m.provisional != nil && m.validated != tuple {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

// unproven reports whether tuple is no path's sending address but one a peer's
// packet named, or none, while a path has another address on a live socket. A
// server sends to an address the peer moves to before validating it, but
// anyone who sees a packet can copy it from an address the server can't send
// to. So a write failing there says nothing about the peer or its paths. It
// may also have been under way since before the path left tuple.
//
// A new path counts as having the address its first packet came from: it has
// no other to go back to.
func (e *ServerEndpoint) unproven(c *Conn, tuple pathTuple) bool {
	home := false
	for id, state := range c.multipath.all() {
		app := state.application
		if app == nil || app.network == nil || c.multipath.abandonment(id) != nil {
			continue
		}
		validated := *app.network
		if m := app.migration; m != nil && m.provisional != nil {
			validated = m.validated
		}
		if validated == tuple {
			return false
		}
		home = home || e.localSocketAvailable(c, validated.local)
	}
	return home
}

// dropUnproven ends every move, probe and answer owed on tuple, which is
// unproven, after a write there failed with cause, as if its validation had
// failed (RFC 9000 §9.3.2).
func (e *ServerEndpoint) dropUnproven(c *Conn, tuple pathTuple, cause error, now time.Time) {
	for id, state := range c.multipath.all() {
		app := state.application
		if app == nil || c.multipath.abandonment(id) != nil {
			continue
		}
		for _, candidate := range slices.Clone(app.localMigrations) {
			if candidate.tuple == tuple {
				candidate.failure = cause
				candidate.validation.state = PathValidationFailed
				candidate.responsePending = nil
				candidate.responseTail = pathResponseQueue{}
				// Under queue pressure it stays, failed, to be retired by
				// the migration service (serviceLocalMigrations).
				_ = c.cancelLocalMigration(id, candidate)
			}
		}
		if m := app.migration; m != nil {
			if m.candidate != nil && m.candidate.tuple == tuple {
				m.candidate = nil
			}
			// Going back hands answers the path owes on tuple to a responder
			// there, so the responders go after it. The probe scheduler
			// retires the CIDs they and the candidate held.
			c.settlePeerAddress(id, app, now)
			m.responders = slices.DeleteFunc(m.responders, func(r *migrationCandidate) bool { return r.tuple == tuple })
		}
		// The address may have been out of credit, which stops the timer.
		c.armPathRecovery(id, now)
	}
	e.sync(c)
}

// withdrawUnsent takes path id's packet number, whose write failed, out of the
// path's recovery, queues its frames again and owes its ACK again: a loss at
// that address isn't the validated one's.
func (c *Conn) withdrawUnsent(id, number uint64) {
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return
	}
	app := state.application
	switch {
	case app.sent.RejectMigrationProbe(number), app.sent.CancelSentRange(number, 1):
		// An ordinary packet, or one that newer ones followed or that is
		// only an ACK.
	case app.sent.RejectMTUProbe(number):
		app.withdrawMTUProbe(number)
	default:
		return
	}
	if app.space.sent.get(number) != nil {
		c.noteReinjectSurvivor(queueLostItems(app.space, app.space, []recovery.Packet{{Number: number}}))
		app.space.sent.remove(number)
		delete(app.space.untracked, number)
	}
	if last := c.lastPathACK; last.bundled && last.pathID == id && last.number == number {
		if from := c.multipath.path(last.ackPath); from != nil && from.application != nil {
			c.restoreBundledACK(from.application.space, last.ackSent, last.generation)
		}
	}
}
