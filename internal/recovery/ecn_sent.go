package recovery

import (
	"github.com/getlantern/photon/internal/wire"
	"time"
)

type ecnTransmission struct {
	marking     ECNMark
	sentAt      time.Time
	currentPath bool
}

// ECNMark is an outgoing IP ECN codepoint. CE is a network congestion signal,
// not a marking the sender may originate.
type ECNMark uint8

const (
	NotECT ECNMark = 0
	ECT1   ECNMark = 1
	ECT0   ECNMark = 2
)

func (m ECNMark) index() int {
	if m == ECT0 {
		return 0
	}
	return 1
}

// CanMarkECN reports whether another marked packet can retain exact evidence
// until acknowledged. At capacity the owner can continue sending Not-ECT
// packets. Each space is bounded independently.
func (r *Sent) CanMarkECN(space Space) bool {
	return space <= Application && r.spaces[space].ecnCount() < r.capacity
}

// reclaimECN, at capacity, drops the evidence of this path's packets no
// longer tracked: declared lost, or ACK-only with their metadata evicted.
// Late ACKs of those are rare, and one that comes then reports more marked
// packets than it newly acknowledges, which feedback validation allows, so
// evidence for truly lost packets doesn't fill the ledger and end marking
// for good. Old-path evidence stays: it keeps the old path's late feedback
// from being attributed to this one. It scans only once a packet with
// evidence has left the ledger since the last scan.
func (r *Sent) reclaimECN(space Space) {
	if space > Application {
		return
	}
	s := &r.spaces[space]
	if s.ecnCount() < r.capacity || !s.ecnReclaimable {
		return
	}
	s.ecnReclaimable = false
	for pn, evidence := range s.ecnPending {
		if s.ledger.get(pn) == nil && evidence.currentPath {
			delete(s.ecnPending, pn)
			s.ecnLost.remove(pn)
			s.ecnDropped.remove(pn)
		}
	}
}

// ECNSent returns cumulative ECT(0)/ECT(1) transmissions in this recovery
// context, including lost and acknowledged packets, excluding local rejections.
// Discard and Retry clear the context. Migration preserves cumulative counts
// and pending marking evidence because the peer retains its counters. The owner
// must revalidate the new path separately without zeroing cumulative feedback.
func (r *Sent) ECNSent(space Space) [2]uint64 {
	if space > Application {
		return [2]uint64{}
	}
	return r.spaces[space].ecnSent
}

// EnableECN starts path testing after the owner establishes that its UDP writer
// supports per-datagram marking. Calling it again does not revive a failed path.
func (r *Sent) EnableECN() {
	if r.ecnPath.State() == ECNDisabled {
		r.ecnPath = *NewECNPath()
	}
}

func (r *Sent) ECNState() ECNPathState { return r.ecnPath.State() }

// ECNMarking selects a marking without advancing time. Production senders use
// ECNMarkingAt to enforce the testing deadline. The owner
// must put this exact marking in Packet.ECN and the outgoing IP datagram.
func (r *Sent) ECNMarking(space Space) ECNMark {
	r.reclaimECN(space)
	if !r.CanMarkECN(space) {
		return NotECT
	}
	return r.ecnPath.Marking()
}

// RejectECNMarking changes the latest committed packet to Not-ECT after a
// synchronous kernel rejection of its ancillary ECN data. No bytes may have
// left the host and no subsequent send/receive may have occurred. The owner may
// then send the identical ciphertext once without marking. Packet number,
// flight bytes, and frame delivery remain committed to that same transmission.
func (r *Sent) RejectECNMarking(space Space, number uint64) bool {
	if space > Application {
		return false
	}
	s := &r.spaces[space]
	evidence, ok := s.ecnGet(number)
	if !ok || !evidence.currentPath || number+1 != s.next {
		return false
	}
	s.ecnSent[evidence.marking.index()]--
	s.ecnDelete(number)
	s.ecnLost.remove(number)
	s.ecnDropped.remove(number)
	if slot := s.ledger.get(number); slot != nil {
		slot.packet.ECN = NotECT
	}
	if space == Application {
		r.rejectECNPath(number, number+1)
	} else {
		r.ecnPath.state = ECNFailed
	}
	return true
}

// ecnRejection is the latest local rejection of ECN marking: the application
// packets from first up to end, and the path's state before it.
type ecnRejection struct {
	first, end uint64
	state      ECNPathState
}

// rejectECNPath fails ECN on the path because a marked write of the packets
// from first up to end was refused.
func (r *Sent) rejectECNPath(first, end uint64) {
	if r.ecnPath.state != ECNFailed {
		r.ecnRejection = ecnRejection{first, end, r.ecnPath.state}
	}
	r.ecnPath.state = ECNFailed
}

// undoECNRejection gives the path its ECN state back if packets cancelled,
// from first up to end, are ones whose marking was rejected: written again
// unmarked they were refused too, so the marking wasn't what was wrong. The
// same error can mean an address there is no route to.
func (r *Sent) undoECNRejection(first, end uint64) {
	e := r.ecnRejection
	if e.end == 0 || first >= e.end || end <= e.first {
		return
	}
	r.ecnRejection = ecnRejection{}
	r.ecnPath.state = e.state
	for i := r.ecnPath.count - 1; i >= 0; i-- {
		if p := r.ecnPath.probes[i]; p.space == Application && p.number >= e.first && p.number < e.end {
			r.ecnPath.forget(Application, p.number)
		}
	}
}

// ECNMarkingAt bounds testing by three base PTO durations without exponential backoff measured
// from the first probe. The deadline is fixed even as PTO backoff grows, so a
// network dropping all ECT packets cannot consume the whole handshake timeout.
// Existing send/PTO scheduling supplies wakeups; this does not schedule traffic.
func (r *Sent) ECNMarkingAt(space Space, now time.Time) ECNMark {
	if r.ecnPath.count > 0 && !r.ecnTestUntil.IsZero() && !now.Before(r.ecnTestUntil) {
		r.ecnPath.endTesting()
	}
	return r.ECNMarking(space)
}

// newestMarked is the latest marked packet an ACK tells of, if any.
type newestMarked struct {
	number uint64
	sentAt time.Time
	ok     bool
}

// ackECN is called only after ACK range/unsent validation. acked are the
// packets f newly acknowledges that recovery still tracks; marks of packets it
// no longer tracks are found through ecnLost and ecnDropped by f's ranges. Neither
// enumerates a peer-supplied range or scans the retained evidence. newest is
// the latest of them sent on the current path.
func (s *packetSpace) ackECN(frame wire.AckFrame, acked []Packet) (newly [2]uint64, newest newestMarked) {
	if s.ecnCount() == 0 {
		return
	}
	count := func(pn uint64) bool {
		if evidence, ok := s.ecnGet(pn); ok {
			newly[evidence.marking.index()]++
			if evidence.currentPath && (!newest.ok || pn > newest.number) {
				newest = newestMarked{number: pn, sentAt: evidence.sentAt, ok: true}
			}
			s.ecnDelete(pn)
		}
		return true
	}
	for i := range acked {
		p := &acked[i]
		count(p.Number)
	}
	s.ecnLost.covered(frame, count)
	s.ecnDropped.covered(frame, count)
	return
}

// A marked packet still in the ledger holds its ECN evidence in its slot
// (ledgerSlot.ecnHeld), where its marking and send time already are; the
// map ecnPending holds the evidence of marked packets outside the ledger:
// declared lost, evicted, abandoned at a path change, or never tracked.
// Sending then acknowledging a packet, the common case, touches no map.

// ecnGet returns pn's evidence, wherever it's held.
func (s *packetSpace) ecnGet(pn uint64) (ecnTransmission, bool) {
	if slot := s.ledger.get(pn); slot != nil && slot.ecnHeld {
		return ecnTransmission{marking: slot.packet.ECN, sentAt: slot.packet.SentAt, currentPath: true}, true
	}
	e, ok := s.ecnPending[pn]
	return e, ok
}

// ecnDelete drops pn's evidence, wherever it's held.
func (s *packetSpace) ecnDelete(pn uint64) {
	if slot := s.ledger.get(pn); slot != nil && slot.ecnHeld {
		slot.ecnHeld = false
		s.ecnInLedger--
		return
	}
	delete(s.ecnPending, pn)
}

// ecnCount is how many marked packets have evidence held.
func (s *packetSpace) ecnCount() int { return len(s.ecnPending) + s.ecnInLedger }

// ecnSpill moves the evidence slot holds, of packet pn, into the map, and
// reports whether it held any.
func (s *packetSpace) ecnSpill(slot *ledgerSlot, pn uint64) bool {
	if !slot.ecnHeld {
		return false
	}
	if s.ecnPending == nil {
		s.ecnPending = make(map[uint64]ecnTransmission)
	}
	s.ecnPending[pn] = ecnTransmission{marking: slot.packet.ECN, sentAt: slot.packet.SentAt, currentPath: true}
	slot.ecnHeld = false
	s.ecnInLedger--
	return true
}

// ecnSpillAll moves all the evidence the ledger holds into the map.
func (s *packetSpace) ecnSpillAll() {
	for pn, ok := s.ledger.first(); ok && s.ecnInLedger > 0; pn, ok = s.ledger.after(pn) {
		s.ecnSpill(s.ledger.get(pn), pn)
	}
}

// ecnDropLedger drops all the evidence the ledger holds.
func (s *packetSpace) ecnDropLedger() {
	for pn, ok := s.ledger.first(); ok && s.ecnInLedger > 0; pn, ok = s.ledger.after(pn) {
		if slot := s.ledger.get(pn); slot.ecnHeld {
			slot.ecnHeld = false
			s.ecnInLedger--
		}
	}
}

// verifyECNEvidence makes each Sent operation that moves evidence check,
// as it returns, that ecnInLedger counts the slots holding evidence, that
// each holds a marked packet's, and that no packet's is held twice; tests
// set it.
var verifyECNEvidence bool

func (r *Sent) checkECNEvidence() {
	r.ecnChecks++
	for i := range r.spaces {
		if r.spaces[i].ledger.len() > 256 && r.ecnChecks%32 != 0 {
			continue
		}
		s := &r.spaces[i]
		held := 0
		for pn, ok := s.ledger.first(); ok; pn, ok = s.ledger.after(pn) {
			slot := s.ledger.get(pn)
			if !slot.ecnHeld {
				continue
			}
			held++
			if slot.packet.ECN == NotECT {
				panic("quic: ECN evidence held for an unmarked packet")
			}
			if _, twice := s.ecnPending[pn]; twice {
				panic("quic: ECN evidence held in the ledger and the map")
			}
		}
		if held != s.ecnInLedger {
			panic("quic: ecnInLedger doesn't count the slots holding evidence")
		}
	}
}
