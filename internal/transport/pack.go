package transport

import (
	"iter"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// A 1-RTT packet carries one queued item, and after it the items queued
// behind it that fit: control frames, and at most one STREAM frame, whole. A
// connection's first round trips queue many small frames at once (connection
// IDs, a session ticket, HANDSHAKE_DONE, an address token), and a packet for
// each doubled the datagrams a short connection takes.
//
// The packet's ledger entry is then a pack: an item with no frame of its own,
// only parts, each acknowledged, lost and charged as if it had been sent
// alone. Packets stay within the minimum QUIC MTU, so that a part is never
// what makes a path reject one.

// packs reports whether a packet may hold other frames with f.
func packs(f wire.Frame) bool {
	stream, ok := f.(wire.StreamFrame)
	return ok && !stream.OmitLength || movableControl(f)
}

// appendRiders appends to payload the frames of the items queued behind the
// queue's head, in order, while the packet stays within limit bytes, and
// returns how many. overhead is what the packet takes besides its payload. A
// STREAM frame joins only if streams allows it and the head isn't one; resent
// allows one that has been sent before. The caller drops the riders if the larger packet can't leave now: they must not
// hold back one that could have left without them.
func (c *Conn) appendRiders(s *numberSpace, payload []byte, overhead, limit int, streams, resent bool) ([]byte, int, error) {
	if c.batch.open || !packs(s.queue[0].frame) {
		return payload, 0, nil
	}
	if _, ok := s.queue[0].frame.(wire.StreamFrame); ok {
		streams, resent = false, false
	}
	riders := 0
	for i := 1; i < len(s.queue); i++ {
		item := s.queue[i]
		if !c.sendable(item) || !packs(item.frame) {
			break
		}
		if _, ok := item.frame.(wire.StreamFrame); ok {
			if !streams && !resent {
				break
			}
			// The head wasn't a STREAM frame, so none has been chosen yet.
			if index, _ := c.prioritizedStreamIndex(s); index > i {
				moveQueueHead(s, index)
				s.uniformTail = nil
				item = s.queue[i]
			}
			if !streams && !item.transmitted || !packs(item.frame) {
				break
			}
			streams, resent = false, false
			if len(item.frame.(wire.StreamFrame).Data)+overhead+len(payload) > limit {
				break
			}
		}
		grown, err := c.pathWireFrame(item.frame).Append(payload)
		if err != nil {
			return nil, 0, err
		}
		if overhead+len(grown) > limit {
			break
		}
		payload, riders = grown, i
	}
	return payload, riders, nil
}

// commitRiders takes the n items behind the queue's head, just sent with it,
// out of the queue, and returns the packet's ledger entry. The caller commits
// the head itself.
func (c *Conn) commitRiders(s *numberSpace, n int, sent func(wire.Frame)) *sendItem {
	head := s.queue[0]
	pack := &sendItem{pack: true}
	pack.ownDelivery.items = append(make([]*sendItem, 0, n+1), s.queue[:n+1]...)
	for _, item := range s.queue[1 : n+1] {
		sent(item.frame)
		c.commitStreamPriority(item)
		item.queued = false
	}
	clear(s.queue[:n])
	s.queue = s.queue[n:]
	s.queue[0] = head
	return pack
}

// parts returns a pack's items. They share storage with a split's (ownDelivery),
// which keeps an item in its size class.
func (i *sendItem) parts() []*sendItem { return i.ownDelivery.items }

// done reports whether nothing of a ledger entry is left to acknowledge: a
// pack's parts may each have been delivered by other packets.
func (i *sendItem) done() bool {
	if i.acked || !i.pack {
		return i.acked
	}
	for _, part := range i.parts() {
		if !part.acked {
			return false
		}
	}
	i.acked = true
	return true
}

// items yields every item the ledger's packets carried, a pack's parts one by
// one. The loop body may remove the number it was given.
func (s *sentItems) items() iter.Seq2[uint64, *sendItem] {
	return func(yield func(uint64, *sendItem) bool) {
		for pn, item := range s.all() {
			if !item.pack {
				if !yield(pn, item) {
					return
				}
				continue
			}
			for _, part := range item.parts() {
				if !yield(pn, part) {
					return
				}
			}
		}
	}
}

// ackRidesHead reports whether an ACK that is due can leave with the queue's
// head, a frame likely to leave it room, rather than ahead of it by itself. STREAM
// data counts only if streams allows it. The caller checks that a packet of the
// minimum QUIC MTU can leave now, and sends the ACK alone after all when it gets
// into no packet.
func ackRidesHead(s *numberSpace, streams bool) bool {
	head := s.queue[0]
	if !packs(head.frame) || !ackBundleable(s, head, head.frame) || !reclaimSent(s, false) {
		return false
	}
	f, ok := head.frame.(wire.StreamFrame)
	return !ok || streams && len(f.Data) <= minimumQUICMTU/2
}

// admits reports whether a packet of size that isn't a probe can leave on a's
// path now.
func (a *pathApplication) admits(size int, now time.Time) bool {
	return a.budget.CanSend(size) && a.windowAllows(size, true, false, false) &&
		a.sent.CanRecord(recovery.Application, true) && a.sent.Outstanding(recovery.Application) < maxSentPackets &&
		a.pacer.DelayFor(now, a.congestion, a.sent.RTT.Smoothed, size) <= 0
}

// noteSent records a connection ID once the frame that issues it is sent.
func (p *pathCIDs) noteSent(f wire.Frame) {
	switch f := f.(type) {
	case wire.NewConnectionIDFrame:
		p.markSent(0, f.Sequence)
	case wire.PathNewConnectionIDFrame:
		p.markSent(f.PathID, f.Sequence)
	}
}

// carriesStreams reports whether a's path, id, may carry STREAM data: it is
// validated, or is the handshake's path and isn't being validated again.
func (a *pathApplication) carriesStreams(id uint64) bool {
	return id == 0 && !a.mtuNeedsValidation || a.validation.state == PathValidated
}

// dataRides reports whether STREAM data may join a packet that path id, a's,
// sends for other reasons: an ACK or control frames. With several paths, the
// scheduler chooses which carries data, by speed and the peer's preference, and
// those packets go before it does. Paths that aren't open yet, known only by
// the connection IDs exchanged for them, don't count.
func (c *Conn) dataRides(a *pathApplication, id uint64) bool {
	if !a.carriesStreams(id) {
		return false
	}
	if len(c.multipath.paths) == 1 {
		return true
	}
	for other, state := range c.multipath.paths {
		if other != id && state.application != nil && c.multipath.abandonment(other) == nil {
			return false
		}
	}
	return true
}
