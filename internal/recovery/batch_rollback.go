package recovery

import "time"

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
		if p, ok := s.packets[pn]; !ok || p.MTUProbe {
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
	if !ok || len(s.rejected)+n > r.capacity {
		return false
	}
	if s.rejected == nil {
		s.rejected = make(map[uint64]struct{})
	}
	for pn := s.next; pn > from; {
		pn--
		p := s.packets[pn]
		s.rejected[pn] = struct{}{}
		if marking, ok := s.ecnPending[pn]; ok {
			s.ecnSent[marking.marking.index()]--
			r.ecnPath.forget(Application, pn)
			delete(s.ecnPending, pn)
		}
		r.remove(s, p)
		if e := r.history.index[transmissionID{Application, pn}]; e != nil {
			delete(r.history.index, transmissionID{Application, pn})
			r.history.order.Remove(e)
		}
	}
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
	for pn := from; pn < s.next; pn++ {
		if evidence, ok := s.ecnPending[pn]; !ok || !evidence.currentPath {
			return false
		}
	}
	for pn := from; pn < s.next; pn++ {
		evidence := s.ecnPending[pn]
		s.ecnSent[evidence.marking.index()]--
		delete(s.ecnPending, pn)
		s.ecnLost.remove(pn)
		s.ecnDropped.remove(pn)
		packet := s.packets[pn]
		packet.ECN = NotECT
		s.packets[pn] = packet
	}
	r.ecnPath.state = ECNFailed
	return true
}
