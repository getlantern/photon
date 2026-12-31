package transport

import (
	"errors"
	"net"
	"syscall"
	"time"
)

// The owner's side of pipelined sends (docs/PIPELINED_SENDS.md): which
// writes go to a socket's writer, and settling their results.

// writerFor returns the owner's writer for socket, making it on first use.
func (s *UDPServer) writerFor(socket *net.UDPConn) *socketWriter {
	s.writersMu.Lock()
	defer s.writersMu.Unlock()
	for _, w := range s.writers {
		if w.socket == socket {
			return w
		}
	}
	if s.writerNotify == nil {
		s.writerNotify = make(chan struct{}, 1)
	}
	w := newSocketWriter(socket, s.writerNotify)
	w.labelID = s.labelID
	s.writers = append(s.writers, w)
	return w
}

// dropRetiredWriters forgets the writers of sockets no longer registered,
// once each has exited and its results are settled, so that a connection that
// keeps moving doesn't collect them. Owner only.
func (s *UDPServer) dropRetiredWriters(e *ServerEndpoint) {
	s.writersMu.Lock()
	defer s.writersMu.Unlock()
	var kept []*socketWriter // a new list: Close reads the old one unlocked
	for _, w := range s.writers {
		address := canonicalPeer(w.socket.LocalAddr().(*net.UDPAddr).AddrPort())
		if e.locals[address] || !w.finished() {
			kept = append(kept, w)
		}
	}
	s.writers = kept
}

// writeHeld reports whether c must wait to build: it has entries queued on
// a writer with no room for another, which its next packet would need.
func (c *Conn) writeHeld() bool {
	return c.queuedWrites > 0 && c.writeQueue != nil && c.writeQueue.full()
}

// clearDuePacing clears c's pacing deadlines that have passed, on the base
// path and every path engine path.
func (c *Conn) clearDuePacing(now time.Time) {
	if !c.pacingAt.IsZero() && !now.Before(c.pacingAt) {
		c.pacingAt = time.Time{}
	}
	if c.multipath == nil {
		return
	}
	for _, state := range c.multipath.all() {
		if app := state.application; app != nil && !app.pacingAt.IsZero() && !now.Before(app.pacingAt) {
			app.pacingAt = time.Time{}
		}
	}
}

// probesHeld reports whether c must hold a probe it has due: probes keep
// their synchronous error handling, so they go only once c's queued writes
// have settled. Holding them also holds c's other packets, so the queue
// drains (the drain barrier).
func (c *Conn) probesHeld() bool { return c.queuedWrites > 0 }

// migrationProbeDue reports whether any of c's paths has a migration that
// may send a probe, or a previous-path probe due at now.
func (c *Conn) migrationProbeDue(now time.Time) bool {
	for id, state := range c.multipath.all() {
		if app := state.application; app != nil && c.multipath.abandonment(id) == nil && (app.migrating() || app.migration.previousDue(now)) {
			return true
		}
	}
	return false
}

// probesHeldSoon reports whether c has a probe due that queueing would
// hold: its batch is written inline instead, so the probe isn't kept
// waiting behind it.
func (c *Conn) probesHeldSoon(now time.Time) bool {
	if app := c.batchPath(); app != nil {
		return app.mtuChallenge != nil || app.migrating() || app.migration.previousDue(now) || app.mtuNeedsValidation
	}
	return c.baseMTUChallenge != nil || c.baseMTUNeedsValidation
}

// newWriteEntry describes a write of data, its packets described by packets
// (nil when they can't be settled), for c on its current path.
func newWriteEntry(c *Conn, storage *batchBuffers, data []byte, segment int, out *Outbound, src packetSource, packets []batchPacket) *writeEntry {
	e := &writeEntry{storage: storage, data: data, segment: segment, local: out.Local, peer: out.Peer, closing: c.Closing(), src: src, marking: out.ECN, conn: c, packets: packets, idleBefore: out.idleBefore, idleFrom: out.idleFrom, idleRevision: c.idleRevision,
		sentAt: c.lastSentAt, eliciting: c.elicitedRevision > out.idleFrom}
	if len(packets) != 0 {
		e.first = packets[0].number
	}
	if app := c.batchPath(); app != nil {
		e.sent, e.network, e.pathEntry = app.sent, app.network, true
	} else {
		e.sent = c.recovery
	}
	return e
}

// tuple returns the addresses e is written between.
func (e *writeEntry) tuple() pathTuple {
	if e.network != nil {
		return pathTuple{e.network.local, e.peer}
	}
	return pathTuple{e.local, e.peer}
}

// queueWrite hands e to w, counting it against its connection.
func (s *UDPServer) queueWrite(w *socketWriter, e *writeEntry) bool {
	e.conn.inWriter.Add(1) // before the writer can see the entry
	if !w.enqueue(e) {
		e.conn.inWriter.Add(-1)
		return false
	}
	e.conn.queuedWrites++
	e.conn.writeQueue = w
	return true
}

// queueSingle queues out, a single packet of a connection with writes
// queued on out's socket, behind them, and reports whether it did. A packet
// on another socket, or with nothing queued ahead, is written inline.
func (s *UDPServer) queueSingle(out *Outbound) bool {
	c := out.Conn
	if c == nil || c.queuedWrites == 0 || c.writeQueue == nil {
		return false
	}
	connection, src := s.outboundRoute(out)
	socket, ok := connection.(*net.UDPConn)
	if !ok || socket != c.writeQueue.socket {
		return false
	}
	var packets []batchPacket
	if c.confirmed && !c.Closing() && s.endpoint.onPrimaryPath(c, out) && (c.batchPath() != nil || c.lastBaseApplication) {
		packets = []batchPacket{c.lastBatchPacket()}
	}
	data := append([]byte(nil), out.Data...)
	return s.queueWrite(c.writeQueue, newWriteEntry(c, nil, data, len(data), out, src, packets))
}

// lastSentDatagram reports whether the last application packet built on the
// connection's sending path carried a DATAGRAM.
func (c *Conn) lastSentDatagram() bool {
	if app := c.batchPath(); app != nil {
		return app.lastSentDatagram
	}
	return c.lastBaseDatagram
}

// queueACK hands an ACK-only packet to its socket's writer when the writer
// has room, so the owner doesn't make the system call itself. A bulk
// receiver's owner sends little else, and writing those ACKs inline cost it
// about a tenth of its time, the stage that bounds Bulk. Only a packet that
// could open a batch qualifies (batchable: confirmed, on the primary path,
// no probe, migration or pending write); the writer settles a failure as it
// does a batch's, and the connection's later packets queue behind it.
func (s *UDPServer) queueACK(out *Outbound) bool {
	c := out.Conn
	if c == nil || !s.endpoint.batchable(out) {
		return false
	}
	// A DATAGRAM keeps no send item either (packets carrying one aren't in
	// the retransmission ledger), so a DATAGRAM with a bundled ACK looks
	// ACK-only to the item check alone.
	p := c.lastBatchPacket()
	if p.item != nil || !p.ack || c.lastSentDatagram() {
		return false
	}
	socket := s.gsoSocket(out)
	if socket == nil {
		return false
	}
	w := s.writerFor(socket)
	if w.full() {
		return false
	}
	data := append([]byte(nil), out.Data...)
	_, src := s.outboundRoute(out)
	return s.queueWrite(w, newWriteEntry(c, nil, data, len(data), out, src, []batchPacket{p}))
}

// settleWrites settles the results writers have posted. The owner runs it
// before each received datagram and each pass of its loop, so a result is
// settled before any ACK that depends on it. With nothing posted it costs
// an atomic load per writer: the owner alone adds writers, so it reads the
// list without writersMu.
func (s *UDPServer) settleWrites(touch func(*Conn)) {
	for _, w := range s.writers {
		if !w.posted.Load() {
			continue
		}
		s.settled = w.take(s.settled[:0])
		for _, done := range s.settled {
			if done.gsoOff {
				s.stopSegmenting(w.socket)
			}
			var now time.Time // only an error's handling needs the time
			if done.err != nil {
				now = time.Now()
			}
			changed := s.settleWrite(done, now)
			if done.final {
				e := done.entry
				e.conn.queuedWrites--
				// A success changes nothing a waiter waits for; an error
				// can close the connection or requeue its data.
				if changed && touch != nil {
					touch(e.conn)
				}
				releaseWriteEntry(e)
			}
		}
		clear(s.settled)
	}
}

// settleWrite applies one result to its connection's state. A result is
// applied only while the connection's path still uses the recovery the
// write was built against. One from an earlier network than the path's
// current one (a migration since) settles its packets but leaves the path's
// MTU and ECN state alone: it says nothing about the new network.
func (s *UDPServer) settleWrite(done writeCompletion, now time.Time) bool {
	e := done.entry
	c := e.conn
	if c.closed {
		return false
	}
	// The path has left e's address, or hasn't validated it.
	unproven := done.err != nil && e.pathEntry && e.network != nil && c.multipath != nil && s.endpoint.unproven(c, e.tuple())
	if done.final && !done.partial {
		// Packets the lost network kept, unless cancelled below, count as
		// sent here too: the idle timeout is what the connection has left to
		// find another.
		lost := done.err != nil && c.outlasts(done.err) && !unproven
		c.settleIdle(e, done.err != nil && !lost)
	}
	if !done.ecnRejected && done.err == nil {
		return false
	}
	if c.Closing() || c.Draining() {
		// Closing or draining has already let go of the recovery state a
		// result would settle, and the connection's remaining job, its
		// close packets or its quiet wait, doesn't depend on what this
		// write did. Removing it now would cut that short. A close packet's
		// own failure can send it to another address, but not that of data
		// queued before it, too large for a link that may carry the close.
		tooLarge := errors.Is(done.err, syscall.EMSGSIZE) && e.segment > minimumQUICMTU
		return done.err != nil && !tooLarge && c.closeToValidated(e.tuple(), e.closing)
	}
	if done.partial && !c.outlasts(done.err) && !unproven {
		s.endpoint.Remove(c) // part of it is on the wire: it can't be cancelled whole
		return true
	}
	space := &c.spaces[applicationSpace]
	limit := c.basePacketPayloadLimit()
	current := true
	if app := c.batchPath(); e.pathEntry {
		if app == nil || app.sent != e.sent {
			return false // the path or its recovery is gone, and its packets with it
		}
		space, limit, current = app.space, app.packetPayloadLimit(), app.network == e.network
	} else if c.multipath != nil || c.recovery != e.sent {
		return false
	}
	if done.ecnRejected {
		if len(e.packets) != 0 {
			e.sent.WithdrawECNRange(e.first, len(e.packets), current)
		}
		return true
	}
	if unproven && (done.partial || !errors.Is(done.err, syscall.EMSGSIZE) || e.segment <= minimumQUICMTU) {
		// If part of it is on the wire it can't be cancelled: the peer may
		// acknowledge that part. All of it then counts as sent, and lost.
		if !done.partial && len(e.packets) != 0 && e.sent.CancelSentRange(e.first, len(e.packets)) {
			c.refreshMetrics()
			requeueRejected(c, space, e.packets)
		}
		s.endpoint.dropUnproven(c, pathTuple{e.network.local, e.peer}, done.err, now)
		return true
	}
	if c.outlasts(done.err) {
		return true // its packets count as sent, and lost
	}
	if !errors.Is(done.err, syscall.EMSGSIZE) || len(e.packets) == 0 || !e.sent.CancelSentRange(e.first, len(e.packets)) {
		s.endpoint.Remove(c)
		return true
	}
	c.refreshMetrics()
	requeueRejected(c, space, e.packets)
	switch {
	case !current || e.segment > limit:
		// Stale: from an earlier network, or one of several batches of
		// the old size, queued before the first failure brought the path
		// down. Its packets are settled; the fallback isn't repeated.
	case e.segment <= minimumQUICMTU:
		s.endpoint.Remove(c) // the path can't carry the minimum size
	case c.batchPath() != nil && c.batchPath().mtu == nil:
		s.endpoint.Remove(c) // nothing to fall back with, as a synchronous rejection
	case !c.fallBackToMinimumSize(now):
		s.endpoint.Remove(c)
	}
	return true
}

func releaseWriteEntry(e *writeEntry) {
	if e.storage != nil {
		clear(e.storage.packets[:])
		clear(e.storage.jobs[:])
		batchStorage.Put(e.storage)
	}
	e.storage, e.data, e.packets, e.jobs, e.conn = nil, nil, nil, nil, nil
}

// hasWriters reports whether the owner has made any socket writer.
func (s *UDPServer) hasWriters() bool {
	s.writersMu.Lock()
	defer s.writersMu.Unlock()
	return len(s.writers) != 0
}

// flushWriters waits, until deadline, for the writers to write what is
// queued: an orderly close sends the CONNECTION_CLOSE packets among it.
func (s *UDPServer) flushWriters(deadline time.Time) {
	s.writersMu.Lock()
	writers := s.writers
	s.writersMu.Unlock()
	for _, w := range writers {
		w.flush(deadline)
	}
}

// stopWriters stops the writers once the sockets have been closed or, if
// borrowed, interrupted with a deadline, waits for them to exit, and
// releases what they never wrote and what they wrote but the owner never
// settled.
func (s *UDPServer) stopWriters() {
	s.writersMu.Lock()
	writers := s.writers
	s.writersMu.Unlock()
	for _, w := range writers {
		unwritten, exited := w.stop()
		for _, e := range unwritten {
			releaseWriteEntry(e)
		}
		<-exited
		for _, done := range w.take(nil) {
			if done.final {
				releaseWriteEntry(done.entry)
			}
		}
	}
}
