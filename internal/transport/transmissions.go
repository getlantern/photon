package transport

import (
	"iter"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// sentPacket is one packet's ledger entry: the items its frames carried, in
// packet order. Most packets carry one, held without an allocation.
type sentPacket struct {
	first *sendItem
	rest  []*sendItem
}

// onePacket is the entry for a packet carrying one item.
func onePacket(item *sendItem) sentPacket { return sentPacket{first: item} }

// items yields the packet's items in packet order.
func (p sentPacket) items() iter.Seq[*sendItem] {
	return func(yield func(*sendItem) bool) {
		if p.first == nil || !yield(p.first) {
			return
		}
		for _, item := range p.rest {
			if !yield(item) {
				return
			}
		}
	}
}

// acked reports whether every item the packet carried is complete, so its
// entry has nothing left for a late ACK to deliver.
func (p sentPacket) acked() bool {
	for item := range p.items() {
		if !item.acked {
			return false
		}
	}
	return true
}

// only returns the packet's item if it carried exactly one, else nil.
func (p sentPacket) only() *sendItem {
	if len(p.rest) != 0 {
		return nil
	}
	return p.first
}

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
	for _, p := range acked {
		packet, ok := source.sent[p.Number]
		if !ok {
			continue
		}
		for item := range packet.items() {
			if !item.acked {
				if err := acknowledgeSendItem(item, complete); err != nil {
					return err
				}
			}
		}
		delete(source.sent, p.Number)
	}
	for pn := range source.untracked {
		packet, ok := source.sent[pn]
		if !ok {
			delete(source.untracked, pn)
			continue
		}
		if ack.Acknowledges(pn) {
			for item := range packet.items() {
				if !item.acked {
					if err := acknowledgeSendItem(item, complete); err != nil {
						return err
					}
				}
			}
		}
		if packet.acked() {
			delete(source.sent, pn)
			delete(source.untracked, pn)
		}
	}
	return nil
}

func pruneAcknowledged(s *numberSpace) {
	for pn, packet := range s.sent {
		if packet.acked() {
			delete(s.sent, pn)
			delete(s.untracked, pn)
		}
	}
}

// queueLostItems permits retransmission on a different path while preserving
// the old packet mapping for late ACKs. A shared item is queued at most once.
func queueLostItems(source, destination *numberSpace, lost []recovery.Packet) {
	noteUntracked(source, lost)
	for _, packet := range lost {
		for sent := range source.sent[packet.Number].items() {
			visitSendLeaves(sent, func(item *sendItem) bool {
				// Another path's ACK may already have completed a shared item.
				if !item.queued && !item.acked {
					item.queued = true
					destination.queue = append(destination.queue, item)
				}
				return false
			})
		}
	}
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
	for _, packet := range s.sent {
		for item := range packet.items() {
			visitSendLeaves(item, func(part *sendItem) bool { add(part); return false })
		}
	}
	clear(s.sent)
	clear(s.queue)
	s.queue = nil
	return out
}

// reclaimSent reports whether s's packet ledger has room for another packet
// carrying frames: maxSentPackets of them, plus probeHeadroom for a PTO
// probe. At capacity it first drops the untracked entries (declared lost or
// abandoned, kept only so a late ACK can still mark their frames delivered;
// dropping one costs at most a duplicate retransmission). A ledger still
// full holds only packets in flight, which ACKs or loss detection will
// release, so the caller waits rather than failing the connection.
func reclaimSent(s *numberSpace, probe bool) bool {
	limit := maxSentPackets
	if probe {
		limit += probeHeadroom
	}
	if len(s.sent) < limit {
		return true
	}
	for pn := range s.untracked {
		delete(s.sent, pn)
		delete(s.untracked, pn)
	}
	return len(s.sent) < limit
}

// noteUntracked records that recovery no longer tracks lost's packets, so
// ACK processing still visits their ledger entries for late ACKs.
func noteUntracked(s *numberSpace, lost []recovery.Packet) {
	for _, packet := range lost {
		if _, ok := s.sent[packet.Number]; ok {
			if s.untracked == nil {
				s.untracked = make(map[uint64]struct{})
			}
			s.untracked[packet.Number] = struct{}{}
		}
	}
}
