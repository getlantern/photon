package transport

import (
	"encoding/binary"
	"errors"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// nextPacketOnPath commits one 1-RTT packet for a prepared path. The owner must
// immediately transmit returned bytes on that path's bound network tuple or
// report write failure through the endpoint. Nil means blocked or no output.
// Path selection and validation timer servicing belong to the scheduler.
func (c *Conn) nextPacketOnPath(id uint64, now time.Time) ([]byte, error) {
	return c.nextPacketOnPathACK(id, id, now)
}

// ackPath selects the received number space; id selects encryption, routing,
// send packet numbers, amplification and flight accounting.
func (c *Conn) nextPacketOnPathACK(id, ackPath uint64, now time.Time) ([]byte, error) {
	return c.nextPacketOnPathMode(id, ackPath, now, true)
}

// allowMTU lets the scheduler defer discovery until ordinary output is blocked.
func (c *Conn) nextPacketOnPathMode(id, ackPath uint64, now time.Time, allowMTU bool) ([]byte, error) {
	return c.nextPacketOnPathSelection(id, ackPath, now, allowMTU, true)
}
func (c *Conn) nextPacketOnPathSelection(id, ackPath uint64, now time.Time, allowMTU, allowResponses bool) ([]byte, error) {
	c.datagramECN = recovery.NotECT
	if err := c.check(); err != nil {
		return nil, err
	}
	if c.multipath == nil || !c.confirmed {
		return nil, ErrHandshakeUnconfirmed
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return nil, errNoPathForControl
	}
	sequence, peer := state.sendingID()
	if len(peer.cid) == 0 {
		return nil, nil
	}
	app := state.application
	// Once migration sends a non-probing packet, newer ordinary traffic on the
	// old tuple would cancel the peer's nomination and consume its reserved CID.
	// Hold this path's ordinary output until commit or cancellation. Candidate
	// challenge/response output uses its separate sender; other paths can run.
	// Still answer old-tuple challenges: the peer may not have completed its
	// independent validation yet and can reject migration until it gets proof.
	// PATH_RESPONSE and padding are probing, so they cannot cancel nomination.
	// Preferred-address validation sends only probing frames, so the established
	// destination must remain usable until proof permits switching.
	if candidate := app.heldMigration(); candidate != nil && candidate.validation.state != PathValidationFailed {
		if !allowResponses || ackPath != id || !app.hasPathResponse() {
			return nil, nil
		}
	}
	if app.mtuNeedsValidation && app.validation.state != PathValidating && app.validation.state != PathValidationFailed {
		if err := c.validateMultipathPath(id); err != nil {
			return nil, c.fail(err)
		}
	}
	s := app.space
	app.pacingAt = time.Time{}
	haveQueued := c.selectPublishedQueue(s)
	for haveQueued {
		item := s.queue[0]
		if !item.acked {
			frame, datagram := item.frame.(wire.DatagramFrame)
			if !datagram || datagramFitsPath(frame, app.packetPayloadLimit(), len(peer.cid)) {
				break
			}
			// Unreliable messages cannot be split after a path-size reduction.
			c.unqueue(item.bytes)
			c.pendingDatagrams--
			item.acked, item.queued, item.frame = true, false, nil
		}
		s.queue[0] = nil
		s.queue = s.queue[1:]
		haveQueued = c.selectPublishedQueue(s)
	}
	// Again after the PTO's own: another path may have answered since, with this
	// probe waiting for room, and no other PTO comes until it goes.
	if app.probePending && c.avoided(app) {
		c.dropStale(app, now)
	}
	// Another path may have answered since the PTO, and carries this one's data.
	s.extraProbe = s.extraProbe && !c.avoided(app)
	// A late ACK can complete the selected retransmission before the probe
	// leaves. Re-select useful data (or PING) without consuming another PTO. A
	// PTO's second probe is selected here first.
	if !app.hasPathResponse() && app.probing() && app.budget.CanSend(1+len(peer.cid)+4+16+1) {
		if err := c.queuePathProbe(id); err != nil {
			return nil, c.fail(err)
		}
	}
	haveQueued = c.selectPublishedQueue(s)
	c.prioritizeStreams(s)
	mtuSize, confirmProbe := 0, false
	// A dead path only teaches a smaller size. And a size probe would go in place
	// of a PTO's, though the path may not carry one that large.
	searchMTU := !app.probing() && !c.avoided(app)
	var f wire.Frame
	var item *sendItem
	ackState := c.multipath.path(ackPath)
	if ackState == nil || ackState.application == nil {
		return nil, errNoPathForControl
	}
	ackApp := ackState.application
	ackApp.space.expireACKDelay(now) // a send at or after the deadline carries the ACK
	if ackPath == id && haveQueued && c.ackCannotRide(ackApp, len(peer.cid), now) {
		ackApp.space.ackPending = true
	}
	if ackPath != id && !ackApp.space.ackPending {
		return nil, nil
	}
	reservedResponse, ackRides := false, false
	response := allowResponses && ackPath == id && app.migrationResponse != nil
	if response {
		f = *app.migrationResponse
	} else if allowResponses && ackPath == id && app.controlResponses.count > 0 {
		f = app.controlResponses.frames[0]
		reservedResponse = true
	} else if allowResponses && ackPath == id && app.queuedPathResponse() {
		item = s.queue[0]
		f = item.frame
	} else if ackRides = ackApp.space.ackPending && allowResponses && ackPath == id && haveQueued && !app.probing() &&
		app.mtuChallenge == nil && ackRidesHead(s, c.dataRides(app, id)) && app.admits(minimumQUICMTU, now); ackApp.space.ackPending && !ackRides && (!allowResponses || !(ackPath == id && haveQueued && app.probing())) {
		ack, err := ackApp.ack(ackPath, now, uint8(c.config.Parameters.AckDelayExponent))
		if err != nil {
			return nil, c.fail(err)
		}
		f = ack
	} else if app.mtuChallenge != nil {
		f = *app.mtuChallenge
	} else if size, confirm, ok := mtuProbeDue(app, searchMTU && (allowMTU || allowResponses && ackPath == id && haveQueued), id, haveQueued && !expendable(s.queue[0].frame), now); ok {
		if ackRides {
			// The probe can't carry the ACK, which goes first.
			return c.nextPacketOnPathSelection(id, ackPath, now, false, false)
		}
		if c.probesHeld() {
			// The probe waits for the connection's queued writes, and so
			// does everything else, or new batches would keep the queue
			// from draining and the probe waiting (the drain barrier).
			return nil, nil
		}
		// A due probe goes ahead of queued data, as quic-go's does, even in
		// the scheduler's ordinary pass (allowMTU false) when the data is
		// this path's own: waiting for an empty queue kept a busy path's
		// search, and with it every packet's size, stalled. allowMTU still
		// alone decides idle probing, so a probe never displaces data
		// another path's queue could lend.
		mtuSize, confirmProbe = size, confirm
		f = wire.PingFrame{}
	} else if haveQueued {
		item = s.queue[0]
		f = item.frame
	} else if searchMTU && allowMTU && app.mtu != nil && (id == 0 || app.validation.state == PathValidated) && !c.probesHeld() {
		if app.mtuBlackhole.confirming {
			// mtuProbeDue has sent any probe that is due: only a pause
			// needs a wakeup.
			if _, due := app.blackholeProbeDue(); due && now.Before(app.mtuPausedUntil) {
				app.pacingAt = app.mtuPausedUntil
			}
			return nil, nil
		}
		var ok bool
		mtuSize, ok = app.mtu.next()
		if !ok {
			return nil, nil
		}
		next := app.mtuNextProbe
		if next.Before(app.mtuPausedUntil) {
			next = app.mtuPausedUntil
		}
		if now.Before(next) {
			app.pacingAt = next
			return nil, nil
		}
		f = wire.PingFrame{}
	} else {
		return nil, nil
	}
	if (id != 0 || app.mtuNeedsValidation) && app.validation.state != PathValidated {
		switch f.(type) {
		case wire.StreamFrame, wire.DatagramFrame:
			return nil, nil
		}
	}
	// challenge and pathResponse hold through the reassignments below: a
	// split STREAM frame stays one, and pathWireFrame maps only multipath
	// frames. Reading them once saves interface calls on every packet.
	frameType := f.Type()
	challenge, pathResponse := frameType == 0x1a, frameType == 0x1b
	if challenge && c.probesHeld() {
		return nil, nil // a path challenge waits for queued writes
	}
	if c.batch.open && (ackPath != id || response || reservedResponse || mtuSize != 0 || challenge || pathResponse) {
		return c.declineForBatch() // probes and responses are sent alone
	}
	if frame, ok := f.(wire.StreamFrame); ok && !app.streamFits(len(peer.cid), frame) {
		if err := c.splitQueuedStream(s, 0, portableStreamPayload); err != nil {
			return nil, c.fail(err)
		}
		item = s.queue[0]
		f = item.frame
	}
	if err := c.prepareApplicationKeys(); err != nil {
		return nil, c.fail(err)
	}
	keys := c.writeKeys(applicationSpace)
	if keys == nil {
		return nil, nil
	}
	limit, _ := keys.UsageLimits()
	if c.sealed[applicationSpace] >= limit {
		if err := c.InitiateKeyUpdateAt(now); err != nil {
			return nil, c.fail(aeadLimitError())
		}
		keys = c.writeKeys(applicationSpace)
	}
	pn := s.nextPacketNumber()
	if pn >= wire.MaxVarint {
		return nil, c.exhaustPacketNumbers()
	}
	if c.batch.open && pn != s.nextPN {
		return c.declineForBatch() // a skip would put an unsent number in the batch
	}
	// A blocked response, by the ledger or congestion, must not suppress
	// non-congestion-controlled ACKs. Nor may queued frames an ACK was to ride with.
	fallbackACK := func() ([]byte, error) {
		if allowResponses && (pathResponse || ackRides) && ackApp.space.ackPending {
			return c.nextPacketOnPathSelection(id, ackPath, now, false, false)
		}
		return nil, nil
	}
	if item != nil && !reclaimSent(s, app.probing() && wire.AckEliciting(f)) {
		// The ledger is full of packets in flight: wait for ACKs.
		return fallbackACK()
	}
	f = c.pathWireFrame(f)
	first := c.greaseQUICBit(0x43)
	if c.applicationKeys.phase {
		first |= 4
	}
	// Built in a local array, which escapes nowhere (sealing copies it):
	// fresh storage each call, without an allocation per packet.
	var headerStorage [1 + 20 + 4]byte
	header := append(headerStorage[:0], first)
	header = append(header, peer.cid...)
	header = binary.BigEndian.AppendUint32(header, uint32(pn))
	payload, err := f.Append(c.packetPayloadBuffer(len(header)))
	if err != nil {
		return nil, c.fail(err)
	}
	// A STREAM frame is valid in any 1-RTT packet from either side: only
	// the rarer frames need the check.
	if _, stream := f.(wire.StreamFrame); c.multipath.baseOnly && !stream {
		if err := wire.ValidateFrame(f, wire.FrameContext{PacketType: wire.OneRTT, SenderIsServer: c.config.Server, ResetStreamAtEnabled: c.peerParams.ResetStreamAt, MaxDatagramFrameSize: c.peerParams.MaxDatagramFrameSize}, len(payload)); err != nil {
			return nil, c.fail(err)
		}
	}
	inFlight := wire.InFlightFrame(f)
	probe := app.probing() && wire.AckEliciting(f)
	bundled, bundledLargest := false, uint64(0)
	if mtuSize == 0 && ackPath == id && ackBundleable(ackApp.space, item, f) && len(header)+len(payload)+minACKSize+16 <= app.packetPayloadLimit() {
		if payload, bundledLargest, bundled, err = c.bundlePathACK(app, ackPath, f, len(header), inFlight, probe, now); err != nil {
			return nil, c.fail(err)
		}
	}
	if ackRides && !bundled {
		return fallbackACK()
	}
	riders := 0
	if alone := len(payload); item != nil && len(s.queue) > 1 && len(header)+alone+16 < minimumQUICMTU && ackPath == id {
		if payload, riders, err = c.appendRiders(s, payload, len(header)+16, min(minimumQUICMTU, app.packetPayloadLimit()), c.dataRides(app, id) || probe && app.carriesStreams(id)); err != nil {
			return nil, c.fail(err)
		}
		if size := len(header) + len(payload) + 16; riders > 0 && !app.admits(size, now) && !(probe && app.budget.CanSend(size)) {
			payload, riders = payload[:alone], 0
		}
	}
	size := len(header) + len(payload) + 16
	if mtuSize != 0 {
		if size > mtuSize {
			return nil, c.fail(errors.New("quic: MTU probe smaller than header"))
		}
		payload = append(payload, make([]byte, mtuSize-size)...)
		size = mtuSize
	}
	if mtuSize == 0 && size > app.packetPayloadLimit() {
		return nil, c.fail(errors.New("quic: multipath frame exceeds packet size"))
	}
	if (challenge || pathResponse) && app.budget.CanSend(1200) {
		payload = append(payload, make([]byte, 1200-size)...)
		size = 1200
	}
	if limit := app.packetPayloadLimit(); c.padFullPackets && riders == 0 && inFlight && mtuSize == 0 && size < limit && size >= limit-fullPacketSlack {
		payload, size = padFullPacket(payload, size, limit, f)
	}
	if c.batch.open && size > c.batch.segment {
		return c.declineForBatch()
	}
	// Only probes may use recovery's headroom beyond maxSentPackets.
	if !app.budget.CanSend(size) || !app.windowAllows(size, inFlight, probe, pathResponse) || !app.sent.CanRecord(recovery.Application, inFlight) || inFlight && !probe && app.sent.Outstanding(recovery.Application) >= maxSentPackets {
		return fallbackACK()
	}
	if inFlight && !probe {
		if delay := app.pacer.DelayFor(now, app.congestion, app.sent.RTT.Smoothed, size); delay > 0 {
			b, err := fallbackACK()
			app.pacingAt = now.Add(delay)
			return b, err
		}
	}
	if c.packetRoutes != nil && (app.network == nil || !c.packetRoutes.reserve(*app.network)) {
		app.routeBlocked = true
		return nil, nil
	}
	if c.batch.open && app.sent.ECNMarkingAt(recovery.Application, now) != c.batch.ecn {
		return c.declineForBatch() // one control message marks every segment
	}
	if err := commitPacketNumber(s, app.sent, pn); err != nil {
		return nil, c.fail(err)
	}
	if !c.batch.open {
		// After the skip above, so a batch opened by this packet holds only
		// numbers that were sent.
		app.sent.CheckpointBatch()
	}
	out, err := c.sealOrDefer(&c.protection, keys, header, payload, pn, uint32(id))
	if err != nil {
		return nil, c.fail(err)
	}
	_, app.lastSentDatagram = f.(wire.DatagramFrame)
	c.sealed[applicationSpace]++
	if err := app.budget.Sent(len(out)); err != nil {
		return nil, c.fail(err)
	}
	if c.config.enableECN {
		app.sent.EnableECN()
	}
	marking := app.sent.ECNMarkingAt(recovery.Application, now)
	if err := app.recordSent(recovery.Packet{ECN: marking, Number: pn, SentAt: now, Bytes: len(out), AckEliciting: wire.AckEliciting(f), InFlight: inFlight, MTUProbe: mtuSize != 0}); err != nil {
		return nil, c.fail(err)
	}
	if inFlight && c.metricsPath(id) {
		c.recordMetrics(app.sent.RTT, app.congestion.Window(), app.sent.BytesInFlight)
	}
	c.datagramECN = marking
	c.datagramECNCommit = ecnCommit{sent: app.sent, space: recovery.Application, number: pn}
	if confirmProbe {
		app.sentBlackholeProbe(pn)
	} else if mtuSize != 0 {
		if err := app.mtu.sent(pn, mtuSize); err != nil {
			return nil, c.fail(err)
		}
		// This is an additional discovery rate limit, not RFC 8899's probe
		// timeout. Packet-loss and flight accounting remain with QUIC
		// recovery. Five RTTs, as quic-go spaces its probes, but never more
		// than a second: a second at least kept a search from finishing
		// within most transfers.
		app.mtuNextProbe = now.Add(app.mtuProbeGap())
		app.mtuTimeoutAt = now.Add(max(16*time.Second, triple(app.sent.RTT.PTO(true, true, time.Duration(c.peerParams.MaxAckDelay)*time.Millisecond, 0))))
	}
	if inFlight {
		app.pacer.Sent(len(out))
	}
	// Only the first use changes the ID, and so the generation that lets
	// the reset-token index skip its scan: rewriting it on every packet
	// made that scan run on nearly every send.
	if !peer.used {
		peer.used = true
		state.peer.setActive(sequence, peer)
	}
	ackSent := c.applicationKeys.ackSent // before an ACK-only packet marks it
	c.noteKeyPhaseACK(f)
	ackOnly := false
	switch f.(type) {
	case wire.AckFrame, wire.PathAckFrame:
		ackOnly = true
	}
	// The ACK an ACK-only packet carries is owed again if a write rejects it,
	// just as a bundled one is.
	c.lastPathACK.bundled, c.lastPathACK.ackSent, c.lastPathACK.pathID, c.lastPathACK.number, c.lastPathACK.generation = bundled || ackOnly, ackSent, id, pn, c.applicationKeys.generation
	c.lastPathACK.ackPath = ackPath
	c.lastPathACK.batchable = mtuSize == 0 && !response && !reservedResponse && !challenge && !pathResponse
	if bundled {
		ackApp.space.clearACK()
		c.noteKeyPhaseACKLargest(ackPath, bundledLargest)
	}
	if item != nil {
		switch f := f.(type) {
		case wire.DatagramFrame:
			c.unqueue(item.bytes)
			c.pendingDatagrams--
		case wire.PathChallengeFrame:
			app.validation.recordSentTo(f, len(out), now, app.sendTuple())
			c.unqueue(item.bytes)
		case wire.PathResponseFrame:
			c.unqueue(item.bytes)
		default:
			if riders == 0 {
				s.sent.set(pn, item)
			} else {
				s.sent.set(pn, c.commitRiders(s, riders, c.multipath.noteSent))
			}
		}
		switch f := f.(type) {
		case wire.NewConnectionIDFrame:
			c.multipath.markSent(0, f.Sequence)
		case wire.PathNewConnectionIDFrame:
			c.multipath.markSent(f.PathID, f.Sequence)
		}
		c.commitStreamPriority(item)
		item.queued = false
		s.queue[0] = nil
		s.queue = s.queue[1:]
	} else if response {
		app.migrationResponse = nil
	} else if reservedResponse {
		app.controlResponses.pop()
	} else if challenge, ok := f.(wire.PathChallengeFrame); ok {
		app.validation.recordSentTo(challenge, len(out), now, app.sendTuple())
		app.mtuChallenge = nil
	} else if mtuSize == 0 {
		ackApp.space.clearACK()
	}
	if wire.AckEliciting(f) && c.avoided(app) {
		// Whatever this asks for may never come, and the path that answers
		// still needs its keepalives.
		c.probedIdleActivity(now)
	} else {
		c.sentIdleActivity(now, wire.AckEliciting(f))
	}
	if probe {
		app.probePending, s.extraProbe = false, app.probePending && s.extraProbe
	}
	c.sentTotals.emitted(len(out))
	if !c.batch.fast {
		c.armApplication(app, len(peer.cid), now)
		c.publishStatistics()
	} // a fast batch arms and publishes once, when it closes
	return out, nil
}

// mtuProbeSpacing is how many smoothed RTTs apart a path's search probes go.
const mtuProbeSpacing = 5

// mtuProbeDue returns the size of the probe the path owes now, if any: a
// suspected black hole's confirmation probe first, then the search's next.
// confirm reports which. haveData is whether anything but a PING is queued.
func mtuProbeDue(app *pathApplication, allowMTU bool, id uint64, haveData bool, now time.Time) (size int, confirm, ok bool) {
	if !allowMTU || app.mtu == nil || !(id == 0 || app.validation.state == PathValidated) || now.Before(app.mtuPausedUntil) {
		return 0, false, false
	}
	if app.mtuBlackhole.confirming {
		size, ok = app.blackholeProbeDue()
		return size, true, ok
	}
	if app.mtuNextProbe.IsZero() && haveData {
		// A search's first probe waits one spacing behind queued data,
		// which goes first; an idle path probes at once.
		app.mtuNextProbe = now.Add(app.mtuProbeGap())
		return 0, false, false
	}
	if now.Before(app.mtuNextProbe) {
		return 0, false, false
	}
	size, ok = app.mtu.next()
	return size, false, ok
}

// mtuProbeGap is how long after a search probe the next may go.
func (a *pathApplication) mtuProbeGap() time.Duration {
	return min(mtuProbeSpacing*a.sent.RTT.Smoothed, time.Second)
}
