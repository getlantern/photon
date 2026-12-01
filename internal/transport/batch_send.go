package transport

import (
	"time"

	"github.com/getlantern/photon/internal/recovery"
)

// A GSO batch (docs/LINUX_IO.md, phase B2) is consecutive 1-RTT packets of
// one base-path connection, sent with one sendmsg that the kernel splits
// into datagrams. It is always the latest packets of the application space,
// with nothing committed in the space after them until the batch is written
// and its errors handled, so a rejected batch can be rolled back whole
// (recovery.Sent.RejectBatch).

// maxBatchBytes bounds a batch, as quic-go does: the latency a burst adds,
// and the owner's batch buffer.
const maxBatchBytes = 20 << 10

// fullPacketSlack is the space a full-size packet may leave unused: stream
// data is queued in pieces sized for the largest headers a packet could
// need (portableStreamPayload), so a full packet's size varies by up to this
// much with its connection IDs, stream offset and any bundled ACK. GSO needs
// equal segments, so on a GSO socket packets within it of the limit are
// padded to the limit (Conn.padFullPackets): at most these bytes per packet,
// for a batch rather than a system call per packet.
const fullPacketSlack = minimumQUICMTU - portableStreamPayload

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
}

func (c *Conn) declineForBatch() ([]byte, error) {
	c.batch.declined = true
	return nil, nil
}

// batchPacket is what rolling back one packet of a batch needs: its number,
// the item it carried (nil for a DATAGRAM, an ACK or nothing retransmittable),
// and the ACK it bundled.
type batchPacket struct {
	number        uint64
	item          *sendItem
	ack, ackSent  bool
	ackGeneration uint64
}

// lastBatchPacket describes the base-path packet just built.
func (c *Conn) lastBatchPacket() batchPacket {
	s := &c.spaces[applicationSpace]
	number := s.nextPN - 1
	return batchPacket{number: number, item: s.sent[number], ack: c.lastBaseACK, ackSent: c.lastBaseACKSent, ackGeneration: c.lastBaseACKGeneration}
}

// batchable reports whether out may open a batch: a confirmed base-path
// connection's 1-RTT packet, written directly by the owner on the
// connection's primary path, that isn't a probe of any kind.
func (e *ServerEndpoint) batchable(out *Outbound) bool {
	c := out.Conn
	return c != nil && out.mtu == nil && out.migration == nil && out.large == nil && out.datagram == nil &&
		c.multipath == nil && c.confirmed && !c.Closing() && c.pendingWrite == nil &&
		c.lastBaseBatchable && c.baseMTUChallenge == nil && !c.baseMTUNeedsValidation &&
		e.onPrimaryPath(c, out)
}

// onPrimaryPath reports whether out is on the path c's packets take: for a
// connection a network owner routes (every connection of an address-aware
// endpoint), the owner's primary path, with no foreign writer attached that
// could route a packet elsewhere.
func (e *ServerEndpoint) onPrimaryPath(c *Conn, out *Outbound) bool {
	owner := e.networks[c]
	if owner == nil {
		return true
	}
	return len(e.foreignWriters[c]) == 0 && owner.primary.local == out.Local && owner.primary.remote == out.Peer
}

// nextBatchPacket asks c, and only c, for a packet to join the batch first
// opened. Nil means c has none ready or declined one that couldn't join.
func (e *ServerEndpoint) nextBatchPacket(c *Conn, first *Outbound, now time.Time, storage []byte) ([]byte, error) {
	if c.closed || c.pendingWrite != nil || !e.onPrimaryPath(c, first) {
		return nil, nil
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
	data, err := c.NextDatagram(now)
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
func (e *ServerEndpoint) extendBatch(first *Outbound, limit int, storage, batch []byte, packets []batchPacket, now time.Time) ([]byte, []batchPacket, error) {
	c, segment := first.Conn, len(first.Data)
	batch = append(batch, first.Data...)
	packets = append(packets, c.lastBatchPacket())
	c.batch = batchConstraint{open: true, segment: segment, ecn: first.ECN}
	defer func() { c.batch = batchConstraint{} }()
	for len(packets) < min(limit, maxGSOSegments) && len(batch)+segment <= maxBatchBytes {
		data, err := e.nextBatchPacket(c, first, now, storage)
		if err != nil {
			return batch, packets, err
		}
		if data == nil {
			break
		}
		batch = append(batch, data...)
		packets = append(packets, c.lastBatchPacket())
		if len(data) < segment {
			break // a short packet ends the batch
		}
	}
	return batch, packets, nil
}

// rejectBatch rolls back a batch that a write rejected with EMSGSIZE, as
// HandleWriteError's baseLarge case rolls back one packet: every packet is
// cancelled in recovery, its retransmittable frames are queued again and
// its DATAGRAM frames dropped, bundled ACKs are owed again, and the path
// falls back to the minimum size and validates it. It reports false, having
// changed nothing, unless packets are exactly the application space's latest.
func (e *ServerEndpoint) rejectBatch(c *Conn, packets []batchPacket, segment int, idleBefore idleActivity, idleRevision uint64, now time.Time) bool {
	s := &c.spaces[applicationSpace]
	if c.multipath != nil || len(packets) == 0 || segment <= minimumQUICMTU || s.nextPN != packets[len(packets)-1].number+1 {
		return false
	}
	for _, p := range packets {
		if s.sent[p.number] != p.item {
			return false
		}
	}
	if !c.recovery.RejectBatch(len(packets)) {
		return false
	}
	lost := make([]recovery.Packet, 0, len(packets))
	for _, p := range packets {
		if p.item != nil {
			lost = append(lost, recovery.Packet{Number: p.number})
		}
	}
	c.queueLost(applicationSpace, lost)
	for _, p := range lost {
		delete(s.sent, p.Number)
		delete(s.untracked, p.Number)
	}
	for i := len(packets) - 1; i >= 0; i-- {
		if p := packets[i]; p.ack {
			c.restoreBundledACK(s, p.ackSent, p.ackGeneration)
		}
	}
	c.basePacketLimit, c.baseMTUNeedsValidation = minimumQUICMTU, true
	c.baseMTUFallbackAt = now
	c.restoreIdleActivity(idleBefore, idleRevision)
	c.retirePathChallenges()
	c.validation = pathValidation{}
	if err := c.ValidatePath(); err != nil {
		e.Remove(c)
		return true
	}
	c.armTimer(now)
	return true
}
