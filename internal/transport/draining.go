package transport

import (
	"github.com/getlantern/photon/internal/recovery"
	"time"
)

// Draining reports whether the socket router must still reserve this
// connection's routing identity while discarding input and sending nothing.
func (c *Conn) Draining() bool { return !c.drainUntil.IsZero() && !c.closed }
func (c *Conn) beginDraining(err error, now time.Time) error {
	if c.Draining() {
		return c.err
	}
	maxDelay := 25 * time.Millisecond
	if c.peerParams != nil {
		maxDelay = time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
	}
	c.drainUntil = now.Add(triple(c.retentionPTO(true, maxDelay)))
	if c.Closing() {
		c.drainUntil = c.closing.until
		c.closing = nil
	}
	c.fail(err)
	if c.pendingWrite != nil {
		c.pendingWrite.release()
	}
	c.retainCompletedReads()
	c.releaseTransportBuffers()
	return c.err
}

// Packet and active stream resources are discarded as draining starts. Complete
// reads of streams handed to the application, accepted or awaiting the engine's
// accept (retainCompletedReads), have separately retained their buffers.
// Routing identities remain until the deadline so late traffic cannot create
// another connection or trigger a stateless reset loop.
func (c *Conn) releaseTransportBuffers() {
	c.allowConnectionWindowIncrease = nil
	c.baseMTUChallenge = nil
	c.onHandshakeComplete, c.onHandshakeConfirmed, c.onPrimaryLocal = nil, nil, nil
	c.discardEarlyKeys()
	if c.payloadScratch != nil {
		clear(c.payloadScratch[:])
	}
	clear(c.decodeScratch)
	c.decodeScratch = nil
	clear(c.decodeFrames[:cap(c.decodeFrames)])
	c.decodeFrames = nil
	c.received.release()
	for _, buffer := range c.sendBuffers {
		clear(buffer[:cap(buffer)])
	}
	c.sendBuffers = nil
	c.cachedSendBufferBytes = 0
	c.candidateInitial = candidateInitialKeys{}
	c.initialRead, c.initialWrite, c.originalInitialRead = nil, nil, nil
	c.applicationKeys = applicationKeys{}
	for i := range c.spaces {
		c.spaces[i].releaseQueue()
		c.spaces[i].sent, c.spaces[i].untracked = sentItems{}, nil
		c.spaces[i].received = nil
		c.spaces[i].clearACK()
		c.spaces[i].discarded = true
		c.recovery.Discard(recovery.Space(i))
		c.tls.DiscardKeys(levels[i])
	}
	c.streams = streamSet{}
	c.validation = pathValidation{}
	c.datagrams = datagramBuffer{}
	c.pendingDatagrams = 0
	c.deferred = nil
	c.deferredBytes = 0
	c.pendingMultipath = nil
	c.pendingMultipathBytes = 0
	c.queuedBytes = 0
	c.reservedResetBytes = 0
	c.timer.DiscardKeys()
	c.pacingAt = time.Time{}
	c.probeAllowance, c.handshakeProbes, c.probeOwed = false, 0, [2]bool{}
	if c.multipath != nil {
		for _, state := range c.multipath.all() {
			app := state.application
			if app == nil {
				continue
			}
			// Preserve CID/address routing while draining, but release every
			// path's payloads, received ranges, recovery ledger and probe state.
			*app.space = numberSpace{discarded: true}
			app.sent.Discard(recovery.Application)
			app.timer.DiscardKeys()
			*app.validation = pathValidation{}
			*app.budget = Amplification{}
			app.keyNumbers = keyPhaseNumbers{}
			app.probePending = false
			app.migration = nil
			app.localMigrations = nil
			app.migrationResponse = nil
			app.pacingAt = time.Time{}
		}
	}
}

// An ACK proves delivery to the transport, not consumption by the application.
// Preserve complete receive buffers across peer close for streams the
// application holds: accepted ones, and prepared ones it may have taken before
// the owner's AcceptPrepared (handedOut). Its accept queue Unprepares the ones
// nobody took when the connection ends, before this runs. Reuse
// existing bounded storage, retaining no packet, send, or cryptographic state.
func (c *Conn) retainCompletedReads() {
	for id, s := range c.streams.objects {
		if !s.handedOut() || s.receive == nil {
			continue
		}
		if s.readTerminal != nil {
			// Reading ended (CancelRead): nothing buffered can be read now,
			// and the application's handle would otherwise keep it.
			s.receive.Discard()
			continue
		}
		// One snapshot: a reader can drain the stream between two checks.
		complete, drained := s.receive.Ended()
		// One the application has already read to its end, which the owner
		// hasn't yet accounted for, is released now: teardown clears it next,
		// and nothing would release it later.
		if drained {
			if s.send == nil || s.send.Complete() {
				c.releaseDrained(id, s)
			}
			continue
		}
		// An incomplete one can't be read to its end now: drop its buffered
		// prefix, as reads of it failed once the connection ended before,
		// rather than leave it to the application's handle. Its reader gets
		// the connection's error.
		if !complete {
			s.receive.Discard()
			continue
		}
		// A complete one is retained; the read that drains it lists it
		// (NoteRead), and CompleteRead then releases it.
		if c.completedReads == nil {
			c.completedReads = make(map[uint64]*streamState)
		}
		c.completedReads[id] = &streamState{receive: s.receive, onRelease: s.onRelease, watcher: s.watcher, resetError: s.resetError}
	}
}
