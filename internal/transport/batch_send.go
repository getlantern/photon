package transport

import (
	"errors"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/packet"
	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// A GSO batch (docs/LINUX_IO.md, phase B2) is consecutive 1-RTT packets of
// one base-path connection, sent with one sendmsg that the kernel splits
// into datagrams. It is always the latest packets of the application space,
// with nothing committed in the space after them until the batch is written
// and its errors handled, so a rejected batch can be rolled back whole
// (recovery.Sent.RejectBatch).

// maxBatchBytes bounds a batch, and so the latency a burst adds and the
// pooled batch buffer. It stays under the kernel's 64 KiB limit on one
// segmented send, with room for the IP and UDP headers. On a c-4 droplet it
// carried the 100-connection scoreboard row about 10% beyond quic-go's
// 20 KiB, and left Bulk and RPC as they were (docs/LINUX_IO.md).
const maxBatchBytes = 63 << 10

// fullPacketSlack is the most space a full-size packet may leave unused. The
// path engine sizes stream data to fill a packet when it can
// (streamPayloadLimit). Otherwise, as on the base path, data is sized for the
// largest headers a packet could need (portableStreamPayload). GSO needs
// equal segments, so on a GSO socket packets within it of the limit are
// padded to the limit (Conn.padFullPackets): at most these bytes per packet,
// for a batch rather than a system call per packet.
const fullPacketSlack = minimumQUICMTU - portableStreamPayload

// padFullPacket pads a packet of size to limit. A short header has no length
// field, so the header stays as it is. The PADDING follows the frames when
// last, the packet's last frame, is one that carries its length; otherwise it
// goes ahead of them, since a last DATAGRAM or STREAM frame without a length
// field runs to the end of the packet. Ahead costs moving the frames.
//
// A control packet within the minimum QUIC MTU stays so: a path that refused a
// larger one would end the connection (bundledSizeLimit).
func padFullPacket(payload []byte, size, limit int, last wire.Frame) ([]byte, int) {
	if size <= minimumQUICMTU && limit > minimumQUICMTU {
		switch last.(type) {
		case wire.StreamFrame, wire.DatagramFrame:
		default:
			return payload, size
		}
	}
	pad, frames := limit-size, len(payload)
	payload = slices.Grow(payload, pad)[:frames+pad]
	if f, ok := last.(wire.StreamFrame); ok && !f.OmitLength {
		clear(payload[frames:])
		return payload, limit
	}
	copy(payload[pad:], payload[:frames])
	clear(payload[:pad])
	return payload, limit
}

// batchConstraint is what a packet must meet to join the open batch: at
// most the segment size (shorter only as the batch's last), the batch's ECN
// marking, in the application space with no packet-number skip due, and not
// path validation. A packet that can't is declined before anything is
// committed, and the owner writes the batch.
type batchConstraint struct {
	open     bool
	segment  int
	ecn      recovery.ECNMark
	declined bool // the last request was declined for the batch
	// fast is set when the batch opened on a connection whose further
	// packets can skip the setup that can't change within the batch
	// (docs/BATCH_BUILD.md, Phase 1). Every packet after the first, fast or
	// not, then leaves the path's timer and statistics to the batch's
	// close, which runs them once.
	fast        bool
	fastState   *pathCIDState
	fastKeys    *packet.Keys
	fastLocal   *localIDs
	fastHighest uint64
	fastActive  int
	// deferSeal: the batch is bound for the socket writer, which seals its
	// further packets (docs/SEAL_OFFLOAD.md). job describes the last packet
	// built unsealed, for extendBatch to place; jobReady says there is one.
	deferSeal bool
	job       sealJob
	jobReady  bool
}

func (c *Conn) declineForBatch() ([]byte, error) {
	c.batch.declined = true
	return nil, nil
}

// batchPacket is what rolling back one packet of a batch needs: its number,
// the item it carried (nil for a DATAGRAM, an ACK or nothing retransmittable),
// and the ACK it carried, bundled or alone.
type batchPacket struct {
	number        uint64
	item          *sendItem
	ack, ackSent  bool
	ackGeneration uint64
}

// batchPath is the path zero application state of a connection that sends
// through the path engine with one path, as every connection of an
// address-aware endpoint does once confirmed (activateBasePath), or nil.
func (c *Conn) batchPath() *pathApplication {
	if c.multipath == nil || !c.multipath.baseOnly {
		return nil
	}
	state := c.multipath.path(0)
	if state == nil || state.application == nil {
		return nil
	}
	return state.application
}

// lastBatchPacket describes the packet just built.
func (c *Conn) lastBatchPacket() batchPacket {
	if app := c.batchPath(); app != nil {
		number := app.space.nextPN - 1
		last := c.lastPathACK
		p := batchPacket{number: number, item: app.space.sent.get(number)}
		if last.pathID == 0 && last.number == number {
			p.ack, p.ackSent, p.ackGeneration = last.bundled, last.ackSent, last.generation
		}
		return p
	}
	s := &c.spaces[applicationSpace]
	number := s.nextPN - 1
	return batchPacket{number: number, item: s.sent.get(number), ack: c.lastBaseACK, ackSent: c.lastBaseACKSent, ackGeneration: c.lastBaseACKGeneration}
}

// batchable reports whether out may open a batch: a confirmed connection's
// ordinary 1-RTT packet on its only path, written directly by the owner,
// that isn't a probe or response of any kind.
func (e *ServerEndpoint) batchable(out *Outbound) bool {
	c := out.Conn
	if c == nil || out.mtu != nil || out.migration != nil || !c.confirmed || c.Closing() || c.pendingWrite != nil || !e.onPrimaryPath(c, out) {
		return false
	}
	if c.multipath == nil {
		return out.large == nil && out.datagram == nil && c.lastBaseBatchable && c.baseMTUChallenge == nil && !c.baseMTUNeedsValidation
	}
	app := c.batchPath()
	last := c.lastPathACK
	return app != nil && app.network != nil && *app.network == (pathTuple{out.Local, out.Peer}) && last.batchable && last.pathID == 0 && last.number+1 == app.space.nextPN &&
		app.mtuChallenge == nil && !app.mtuNeedsValidation && !app.migrating()
}

// moreToSend reports whether c has anything queued that a packet after the
// one just built could carry. Asking for one costs a whole pass of the packet
// builder, which a request-response exchange, a packet at a time, would pay
// on every packet for nothing.
func (c *Conn) moreToSend() bool {
	s := &c.spaces[applicationSpace]
	if app := c.batchPath(); app != nil {
		s = app.space
	}
	for _, item := range s.queue {
		if c.sendable(item) {
			return true
		}
	}
	return false
}

// migrating reports whether the path has a migration under way, whose
// probes and switch a batch mustn't straddle.
func (a *pathApplication) migrating() bool {
	return len(a.localMigrations) != 0 || (a.migration != nil && (a.migration.candidate != nil || a.migration.responding()))
}

// onPrimaryPath reports whether out is on the path c's packets take: for a
// connection a network owner routes, the owner's primary path, with no
// foreign writer attached that could route a packet elsewhere.
func (e *ServerEndpoint) onPrimaryPath(c *Conn, out *Outbound) bool {
	owner := e.networks[c]
	if owner == nil {
		return true
	}
	if len(e.foreignWriters[c]) != 0 {
		return false
	}
	if app := c.batchPath(); app != nil {
		return app.network != nil && app.network.local == out.Local && app.network.remote == out.Peer
	}
	return owner.primary.local == out.Local && owner.primary.remote == out.Peer
}

// nextBatchPacket asks c, and only c, for a packet to join the batch first
// opened. Nil means c has none ready or declined one that couldn't join.
func (e *ServerEndpoint) nextBatchPacket(c *Conn, first *Outbound, now time.Time, storage []byte) ([]byte, error) {
	if c.closed || c.pendingWrite != nil || !e.onPrimaryPath(c, first) {
		return nil, nil
	}
	app := c.batchPath()
	// A due previous-path probe would be built next, to another address.
	// Asked with the time the packet is built at, the answer can't go stale.
	if c.multipath != nil && (app == nil || app.migrating() || app.migration.previousDue(now)) {
		return nil, nil
	}
	if c.batch.fast && c.batchFastStill() {
		return e.nextFastBatchPacket(c, app, now, storage)
	}
	e.refreshForwardPublication(c)
	if e.networks[c] != nil {
		// As the owner's nextRouted does: a packet may advertise connection
		// IDs, which the router must hold first.
		if err := e.router.Sync(c); err != nil {
			return nil, err
		}
	}
	c.sealStorage = storage
	var data []byte
	var err error
	if app != nil {
		var id uint64
		var tuple pathTuple
		id, tuple, data, err = c.nextBoundMultipathPacket(now)
		if err == nil && data != nil && (id != 0 || tuple != *app.network) {
			// Unreachable while the path is alone and not migrating, which
			// was checked above; the packet is committed, so fail loudly.
			err = c.fail(errors.New("quic: a GSO batch's packet left its path"))
			data = nil
		}
	} else {
		data, err = c.NextDatagram(now)
	}
	c.sealStorage = nil
	if syncErr := e.syncAt(c, now); syncErr != nil {
		return nil, syncErr
	}
	return data, err
}

// extendBatch appends first, which must be batchable, to batch, then asks
// its connection for packets to follow it, up to limit packets, the
// kernel's segment limit and maxBatchBytes. A packet shorter than first ends
// the batch. It returns the batch, each packet's rollback description, and
// the error that ended it, if the connection failed building a packet: only
// then may storage have been overwritten without a packet to show for it.
func (e *ServerEndpoint) extendBatch(first *Outbound, limit int, storage, batch []byte, packets []batchPacket, now time.Time) (_ []byte, _ []batchPacket, err error) {
	batch, packets, _, err = e.extendBatchJobs(first, limit, storage, batch, packets, nil, false, now)
	return batch, packets, err
}

// extendBatchJobs is extendBatch, which with deferSeal leaves the further
// packets unsealed and returns, in jobs, how to seal each one later.
func (e *ServerEndpoint) extendBatchJobs(first *Outbound, limit int, storage, batch []byte, packets []batchPacket, jobs []sealJob, deferSeal bool, now time.Time) (_ []byte, _ []batchPacket, _ []sealJob, err error) {
	c, segment := first.Conn, len(first.Data)
	batch = append(batch, first.Data...)
	packets = append(packets, c.lastBatchPacket())
	c.batch = batchConstraint{open: true, segment: segment, ecn: first.ECN, deferSeal: deferSeal}
	e.openFastBatch(c)
	defer func() {
		// What fast packets skipped runs once, after the last of them.
		if closeErr := e.closeFastBatch(c, now); closeErr != nil && err == nil {
			err = closeErr
		}
		c.batch = batchConstraint{}
	}()
	for len(packets) < min(limit, maxGSOSegments) && len(batch)+segment <= maxBatchBytes {
		// Build the packet straight into the batch's free tail when it has
		// room for anything storage could hold, so joining the batch costs
		// no copy.
		into := storage
		if tail := batch[len(batch):cap(batch)]; len(tail) >= cap(storage) {
			into = tail
		}
		data, err := e.nextBatchPacket(c, first, now, into)
		if c.batch.jobReady {
			c.batch.jobReady = false
			if err == nil && data != nil {
				job := c.batch.job
				job.offset = len(batch)
				jobs = append(jobs, job)
			}
		}
		if err != nil {
			return batch, packets, jobs, err
		}
		if data == nil {
			break
		}
		if tail := batch[len(batch):cap(batch)]; len(data) > 0 && len(data) <= len(tail) && &data[0] == &tail[0] {
			batch = batch[:len(batch)+len(data)]
		} else {
			batch = append(batch, data...)
		}
		packets = append(packets, c.lastBatchPacket())
		if len(data) < segment {
			break // a short packet ends the batch
		}
	}
	return batch, packets, jobs, nil
}

// rejectBatch rolls back a batch that a write rejected with EMSGSIZE, as
// HandleWriteError rolls back one packet (its baseLarge case on the base
// path, its large case on path zero): every packet is cancelled in
// recovery, its retransmittable frames are queued again and its DATAGRAM
// frames dropped, carried ACKs are owed again, and the path falls back to
// the minimum size and validates it. It reports false, having changed
// nothing, unless packets are exactly the application space's latest.
func (e *ServerEndpoint) rejectBatch(c *Conn, packets []batchPacket, segment int, idleBefore idleActivity, idleRevision uint64, now time.Time) bool {
	if len(packets) == 0 || segment <= minimumQUICMTU {
		return false
	}
	app := c.batchPath()
	if c.multipath != nil && (app == nil || app.mtu == nil) {
		return false
	}
	s, sent := &c.spaces[applicationSpace], c.recovery
	if app != nil {
		s, sent = app.space, app.sent
	}
	if s.nextPN != packets[len(packets)-1].number+1 {
		return false
	}
	for _, p := range packets {
		if s.sent.get(p.number) != p.item {
			return false
		}
	}
	if !sent.RejectBatch(len(packets)) {
		return false
	}
	requeueRejected(c, s, packets)
	c.refreshMetrics()
	c.restoreIdleActivity(idleBefore, idleRevision)
	if !c.fallBackToMinimumSize(now) {
		e.Remove(c)
	}
	return true
}

// requeueRejected queues again the retransmittable frames of rejected
// packets still in s's ledger of items, dropping DATAGRAM frames, and owes
// again the ACKs they carried.
func requeueRejected(c *Conn, s *numberSpace, packets []batchPacket) {
	lost := make([]recovery.Packet, 0, len(packets))
	for _, p := range packets {
		if p.item != nil && s.sent.get(p.number) == p.item {
			lost = append(lost, recovery.Packet{Number: p.number})
		}
	}
	c.noteReinjectSurvivor(queueLostItems(s, s, lost))
	for _, p := range lost {
		s.sent.remove(p.Number)
		delete(s.untracked, p.Number)
	}
	for i := len(packets) - 1; i >= 0; i-- {
		if p := packets[i]; p.ack {
			c.restoreBundledACK(s, p.ackSent, p.ackGeneration)
		}
	}
}

// fallBackToMinimumSize drops the connection's only path to the minimum
// size after a write too large for it, and validates the path there. It
// reports false if validation can't start, and the connection must go.
func (c *Conn) fallBackToMinimumSize(now time.Time) bool {
	if app := c.batchPath(); app != nil {
		c.multipath.forgetMTU(app)
		app.resetMTU()
		app.mtuNeedsValidation = true
		app.mtu.upper = minimumQUICMTU
		app.updateMTURaise(now)
		c.armPathRecovery(0, now)
		return true
	}
	c.basePacketLimit, c.baseMTUNeedsValidation = minimumQUICMTU, true
	c.baseMTUFallbackAt = now
	c.retirePathChallenges()
	c.validation = pathValidation{}
	if err := c.ValidatePath(); err != nil {
		return false
	}
	c.armTimer(now)
	return true
}
