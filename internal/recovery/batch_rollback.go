package recovery

import (
	"slices"
	"time"
)

// A GSO batch is the application space's latest packets, built one after
// another and written in one system call (docs/LINUX_IO.md). A write that
// rejects the batch rejects all of them, but RejectLargePacket and
// RejectECNMarking undo only a space's latest packet. These range forms
// undo the batch: everything since a checkpoint taken when it opened.

// batchCheckpoint is the application space's state when a batch opened.
type batchCheckpoint struct {
	set               bool
	next              uint64
	lastEliciting     time.Time
	previousEliciting time.Time
}

// CheckpointBatch records the application space's state before the packets
// of a GSO batch are built, for RejectBatch and RejectBatchECN.
func (r *Sent) CheckpointBatch() {
	s := &r.spaces[Application]
	r.batch = batchCheckpoint{set: true, next: s.next, lastEliciting: s.lastEliciting, previousEliciting: s.previousEliciting}
}

// batchRange returns the first packet number of a batch of n packets built
// since the checkpoint, or false if the space has moved on by any other
// number of packets, or any of them isn't in the ledger or is an MTU probe:
// the batch must be exactly the space's latest packets, and probes are sent
// alone.
func (r *Sent) batchRange(n int) (uint64, bool) {
	s := &r.spaces[Application]
	if !r.batch.set || n < 1 || s.next < r.batch.next || s.next-r.batch.next != uint64(n) {
		return 0, false
	}
	for pn := r.batch.next; pn < s.next; pn++ {
		if p, ok := s.ledger.packet(pn); !ok || p.MTUProbe {
			return 0, false
		}
	}
	return r.batch.next, true
}

// RejectBatch cancels a GSO batch of n packets that a write rejected
// (EMSGSIZE), as RejectLargePacket cancels one: each becomes unacknowledgeable
// and leaves bytes in flight, its ECN evidence and the congestion history.
// Unlike RejectLargePacket it takes packets of any size, so a batch's short
// last packet is cancelled with the rest, and ACK-only packets. It changes
// nothing and reports false unless the batch is exactly the application
// space's packets since CheckpointBatch, none of them an MTU probe. Packet
// numbers are never reused.
func (r *Sent) RejectBatch(n int) bool {
	from, ok := r.batchRange(n)
	s := &r.spaces[Application]
	if !ok || !s.rejected.makeRoom(n, r.capacity) {
		return false
	}
	r.cancelRange(from, s.next)
	s.lastEliciting, s.previousEliciting = r.batch.lastEliciting, r.batch.previousEliciting
	r.batch = batchCheckpoint{}
	return true
}

// RejectBatchECN withdraws the ECN marking of a GSO batch of n packets that
// the path rejected, as RejectECNMarking does for one, before the batch is
// written again unmarked. The packets stay in flight. It changes nothing and
// reports false unless the batch is exactly the application space's packets
// since CheckpointBatch, none of them an MTU probe, each with current-path
// ECN evidence.
func (r *Sent) RejectBatchECN(n int) bool {
	from, ok := r.batchRange(n)
	if !ok {
		return false
	}
	s := &r.spaces[Application]
	return r.withdrawECN(from, s.next, true)
}

// CancelSentRange cancels the n application packets from first that a write
// rejected (EMSGSIZE), as RejectBatch does, when newer packets were built
// before the rejection came back: a pipelined write's (docs/PIPELINED_SENDS.md).
// Every number of the range becomes unacknowledgeable and stays out of the
// reordering gap. Each packet still tracked leaves bytes in flight, its ECN
// evidence and the congestion history, so the loss counts as neither
// congestion nor persistent congestion. The newer packets, and the eliciting
// timestamps they set, stand; without newer ones, the PTO goes back to the
// newest ack-eliciting packet still in flight.
//
// The owner settles a write's completion before anything could retire its
// packets, but as a backstop a range part of which has left the ledger is
// accepted: its numbers are recorded, and what is still tracked cancelled.
// It changes nothing and reports false if the range runs past the space's
// packets, holds an MTU probe, a skipped or detached number or a number already
// rejected, or is longer than capacity.
func (r *Sent) CancelSentRange(first uint64, n int) bool {
	end, ok := r.sentRange(first, n)
	s := &r.spaces[Application]
	if !ok || n > r.capacity {
		return false
	}
	for pn := first; pn < end; pn++ {
		if s.rejected.contains(pn) || slices.Contains(s.skipped, pn) || s.detached.contains(pn) {
			return false
		}
	}
	s.rejected.makeRoom(n, r.capacity)
	r.cancelRange(first, end)
	return true
}

// WithdrawECNRange withdraws the ECN marking of the n application packets
// from first, as RejectBatchECN does, when newer packets were built before
// the path's rejection came back. The packets stay in flight. With failPath,
// ECN fails on the path. Without it, for a rejection from an earlier network
// than the path's current one, the path's ECN state is left alone, and the
// marks are withdrawn though a path change has made their evidence old-path:
// the packets went unmarked, so no count will report them. As a backstop,
// packets whose evidence is already gone are passed over. It changes nothing
// and reports false if the range runs past the space's packets or holds an
// MTU probe.
func (r *Sent) WithdrawECNRange(first uint64, n int, failPath bool) bool {
	end, ok := r.sentRange(first, n)
	if !ok {
		return false
	}
	if failPath {
		r.withdrawECN(first, end, false)
	} else {
		r.withdrawStaleECN(first, end)
	}
	return true
}

// withdrawStaleECN withdraws the marks of packets from first to end whatever
// path their evidence belongs to. An old-path mark also leaves ecnOld, the
// marks sent before the path change that a report may still account for.
func (r *Sent) withdrawStaleECN(first, end uint64) {
	if verifyECNEvidence {
		defer r.checkECNEvidence()
	}
	s := &r.spaces[Application]
	for pn := first; pn < end; pn++ {
		evidence, ok := s.ecnGet(pn)
		if !ok {
			continue
		}
		s.ecnSent[evidence.marking.index()]--
		if !evidence.currentPath {
			s.ecnOld -= min(s.ecnOld, 1)
		}
		s.ecnDelete(pn)
		s.ecnLost.remove(pn)
		s.ecnDropped.remove(pn)
		if slot := s.ledger.get(pn); slot != nil {
			slot.packet.ECN = NotECT
		}
	}
}

// sentRange returns the end of the n application packets from first, if
// the range lies below the space's next number and none of its tracked
// packets is an MTU probe.
func (r *Sent) sentRange(first uint64, n int) (uint64, bool) {
	s := &r.spaces[Application]
	if n < 1 || first >= s.next || uint64(n) > s.next-first {
		return 0, false
	}
	end := first + uint64(n)
	for pn := first; pn < end; pn++ {
		if p, ok := s.ledger.packet(pn); ok && p.MTUProbe {
			return 0, false
		}
	}
	return end, true
}

// cancelRange records the application numbers from first up to end as
// rejected and cancels the packets among them still tracked.
func (r *Sent) cancelRange(first, end uint64) {
	if verifyECNEvidence {
		defer r.checkECNEvidence()
	}
	s := &r.spaces[Application]
	s.rejected.add(first, end-1)
	var newest time.Time // of the ack-eliciting packets cancelled
	for pn := end; pn > first; {
		pn--
		// A packet declared lost has left the ledger but keeps its ECN
		// evidence and its lost history record: those go too, or the
		// cancelled packet would still count in ECN totals and toward
		// persistent congestion.
		if marking, ok := s.ecnGet(pn); ok {
			s.ecnSent[marking.marking.index()]--
			if !marking.currentPath {
				// A mark from before a path change that never left: no
				// report will account for it (see ecnOld).
				s.ecnOld -= min(s.ecnOld, 1)
			}
			r.ecnPath.forget(Application, pn)
			s.ecnDelete(pn)
			s.ecnLost.remove(pn)
			s.ecnDropped.remove(pn)
		}
		if p, tracked := s.ledger.packet(pn); tracked {
			r.remove(s, &p)
			if p.AckEliciting && p.SentAt.After(newest) {
				newest = p.SentAt
			}
		}
		if e := r.history.lookup(transmissionID{Application, pn}); e != nil {
			r.history.forget(e)
		}
	}
	if !newest.IsZero() && newest.Equal(s.lastEliciting) {
		s.restoreEliciting()
	}
	r.undoECNRejection(first, end)
}

// restoreEliciting dates the PTO by the newest ack-eliciting packet still in
// flight, once a later one turns out never to have left.
func (s *packetSpace) restoreEliciting() {
	oldest, ok := s.ledger.first()
	if !ok {
		return
	}
	for pn := s.next; pn > oldest; {
		pn--
		if slot := s.ledger.get(pn); slot != nil && slot.packet.AckEliciting {
			s.lastEliciting, s.previousEliciting = slot.packet.SentAt, slot.packet.SentAt
			return
		}
	}
}

// withdrawECN withdraws the marking of the application packets from first
// up to end and fails ECN on the path. Strict, it changes nothing and
// reports false unless every packet has current-path evidence; otherwise
// packets without it are passed over.
func (r *Sent) withdrawECN(first, end uint64, strict bool) bool {
	s := &r.spaces[Application]
	if strict {
		for pn := first; pn < end; pn++ {
			if evidence, ok := s.ecnGet(pn); !ok || !evidence.currentPath {
				return false
			}
		}
	}
	for pn := first; pn < end; pn++ {
		evidence, ok := s.ecnGet(pn)
		if !ok || !evidence.currentPath {
			continue
		}
		s.ecnSent[evidence.marking.index()]--
		s.ecnDelete(pn)
		s.ecnLost.remove(pn)
		s.ecnDropped.remove(pn)
		if slot := s.ledger.get(pn); slot != nil {
			slot.packet.ECN = NotECT
		}
	}
	r.rejectECNPath(first, end)
	return true
}
