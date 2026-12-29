package transport

import (
	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// acknowledgeItems runs completion once per logical item, including late ACKs
// for transmissions already declared lost. Retransmissions share item pointers,
// even across paths. The owner validates ACK-of-unsent before calling this.
// acked is recovery's newly acknowledged packets for ack; with source's
// untracked packets, they are the only entries ack can complete, so the cost
// is theirs, not the whole ledger's. Completed entries leave the ledger, and
// so do untracked ones whose items another packet completed.
func acknowledgeItems(source *numberSpace, ack wire.AckFrame, acked []recovery.Packet, complete func(*sendItem) error) error {
	// An entry leaves only once its item is complete. A refused completion
	// returns an error, on which every caller fails the connection.
	for i := range acked {
		p := &acked[i]
		item := source.sent.get(p.Number)
		ok := item != nil
		if !ok {
			continue
		}
		if !item.acked {
			if err := acknowledgeSendItem(item, complete); err != nil {
				return err
			}
		}
		source.sent.remove(p.Number)
	}
	for pn := range source.untracked {
		item := source.sent.get(pn)
		ok := item != nil
		switch {
		case !ok:
			delete(source.untracked, pn)
			continue
		case !item.acked && ack.Acknowledges(pn):
			if err := acknowledgeSendItem(item, complete); err != nil {
				return err
			}
		}
		if item.acked {
			source.sent.remove(pn)
			delete(source.untracked, pn)
		}
	}
	return nil
}

func pruneAcknowledged(s *numberSpace) {
	for pn, item := range s.sent.all() {
		if item.acked {
			s.sent.remove(pn)
			delete(s.untracked, pn)
		}
	}
}

// queueLostItems permits retransmission on a different path while preserving
// the old packet mapping for late ACKs. A shared item is queued at most once.
func queueLostItems(source, destination *numberSpace, lost []recovery.Packet) (survivor bool) {
	return queueLostItemsSplit(source, destination, destination, lost)
}

// queueLostItemsSplit is queueLostItems with STREAM data queued on streams
// and every other frame on destination. It reports whether a loss left
// reinjected data with only its other copy in flight.
func queueLostItemsSplit(source, destination, streams *numberSpace, lost []recovery.Packet) (survivor bool) {
	for _, packet := range lost {
		if _, done := source.untracked[packet.Number]; done {
			continue // moved off a silent path (rescueSilentPath)
		}
		if source.sent.get(packet.Number) != nil {
			source.untrack(packet.Number)
		}
		visitSendLeaves(source.sent.get(packet.Number), func(item *sendItem) bool {
			// Another path's ACK may already have completed a shared item.
			if !item.queued && !item.acked {
				if item.reinjected {
					item.reinjected, survivor = false, true
					return false
				}
				item.queued = true
				if _, ok := item.frame.(wire.StreamFrame); ok {
					streams.appendQueue(item)
				} else {
					destination.appendQueue(item)
				}
			}
			return false
		})
	}
	return survivor
}

// detachItems transfers reliable data out of a disposed path. Include queued
// items and already-declared-lost transmissions, which need not remain in the
// recovery packet ledger. An item queued on another path keeps its queue flag.
func detachItems(s *numberSpace) []*sendItem {
	seen := make(map[*sendItem]bool)
	out := make([]*sendItem, 0, len(s.queue))
	add := func(item *sendItem) {
		if !item.acked && !seen[item] {
			seen[item] = true
			out = append(out, item)
		}
	}
	for _, item := range s.queue {
		item.queued = false
		visitSendLeaves(item, func(part *sendItem) bool { add(part); return false })
	}
	for _, item := range s.sent.all() {
		visitSendLeaves(item, func(part *sendItem) bool { add(part); return false })
	}
	s.sent.clear()
	s.releaseQueue()
	return out
}

// reclaimSent reports whether s's packet ledger has room for another packet
// carrying frames: maxSentPackets of them, plus probeHeadroom for a PTO
// probe. At capacity it first drops the untracked entries (declared lost,
// abandoned or moved off a silent path, kept only so a late ACK can still mark their frames delivered;
// dropping one costs at most a duplicate retransmission). A ledger still
// full holds only packets in flight, which ACKs or loss detection will
// release, so the caller waits rather than failing the connection.
func reclaimSent(s *numberSpace, probe bool) bool {
	limit := maxSentPackets
	if probe {
		limit += probeHeadroom
	}
	if s.sent.len() < limit {
		return true
	}
	for pn := range s.untracked {
		s.sent.remove(pn)
		delete(s.untracked, pn)
	}
	return s.sent.len() < limit
}

// noteUntracked records that recovery no longer tracks lost's packets, so
// ACK processing still visits their ledger entries for late ACKs.
func noteUntracked(s *numberSpace, lost []recovery.Packet) {
	for _, packet := range lost {
		if s.sent.get(packet.Number) != nil {
			s.untrack(packet.Number)
		}
	}
}

func (s *numberSpace) untrack(pn uint64) {
	if s.untracked == nil {
		s.untracked = make(map[uint64]struct{})
	}
	s.untracked[pn] = struct{}{}
}

// push appends item to the queue. Items leave from the front by reslicing,
// so an array is never reused by append and every one would end up garbage:
// when the queue's array is full and the array it started in has room for
// twice what's queued, push moves the queue back to that array's start.
// releaseQueue drops the queue and the array push reuses, so neither keeps
// a discarded item reachable.
func (s *numberSpace) releaseQueue() {
	clear(s.queue)
	clear(s.queueBase[:cap(s.queueBase)])
	s.queue, s.queueBase = nil, nil
}

// appendQueue appends to the queue, moving queueBase to the queue's array
// when the append reallocates it, so the old array keeps nothing reachable.
func (s *numberSpace) appendQueue(items ...*sendItem) {
	before := cap(s.queue)
	s.queue = append(s.queue, items...)
	if cap(s.queue) != before {
		s.queueBase = s.queue[:0]
	}
}

// removeQueued takes item out of the queue, keeping the order of the rest,
// and clears the slot it frees so the array keeps nothing reachable.
func (s *numberSpace) removeQueued(item *sendItem) {
	kept := s.queue[:0]
	for _, queued := range s.queue {
		if queued != item {
			kept = append(kept, queued)
		}
	}
	clear(s.queue[len(kept):])
	s.queue = kept
}

func (s *numberSpace) push(item *sendItem) {
	if n := len(s.queue); n == cap(s.queue) && cap(s.queueBase) > 0 && cap(s.queueBase) >= 2*n {
		moved := copy(s.queueBase[:n], s.queue)
		clear(s.queueBase[moved:cap(s.queueBase)])
		s.queue = s.queueBase[:moved]
	}
	before := cap(s.queue)
	s.queue = append(s.queue, item)
	if cap(s.queue) != before {
		s.queueBase = s.queue[:0]
	}
}
