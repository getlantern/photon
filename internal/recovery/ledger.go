package recovery

import (
	"cmp"
	"slices"
)

// packetLedger holds a packet-number space's tracked packets in a ring of
// slots indexed by packet number. Packets are added in ascending number and
// removed in any order, so the ring spans the oldest packet still tracked to
// the newest, with empty slots where packets were removed or never tracked
// (skipped numbers, pure ACKs dropped while the ledger was full). It replaces
// a map of packets plus a send-order list and its map of nodes: four map
// operations and an allocation per packet, sent and acknowledged, for what
// is a deque, since acknowledgments mostly remove from the front.
type packetLedger struct {
	slots []ledgerSlot // length a power of two
	head  int          // slot of base
	base  uint64       // packet number of the oldest slot spanned
	span  int          // slots from base to the newest packet
	count int          // packets present, in the ring and in old
	// old holds, ascending, packets the ring spilled: ones that lingered so
	// long behind newer packets that keeping them in the ring would span
	// more than limit slots. Every one is older than the ring's packets.
	old   []ledgerSlot
	limit int
}

type ledgerSlot struct {
	packet  Packet
	present bool
	ackNode *packetNode // its node in the space's pure-ACK order, if a pure ACK
	// ecnHeld means the slot holds the packet's ECN evidence: its marking
	// and send time are the packet's own, and it's always the current
	// path's, since ResetForPathChange moves every slot's evidence to the
	// map before the ledger goes. See packetSpace.ecnGet.
	ecnHeld bool
}

// minLedgerSlots is the smallest ring; idleLedgerSlots, the largest one an
// empty ledger keeps, so a connection that once had a large flight in
// flight doesn't hold its ring while idle.
const (
	minLedgerSlots  = 4
	idleLedgerSlots = 256
)

// maxLedgerSpan bounds a ring holding up to capacity entries: twice that,
// for the gaps removals leave, plus a margin so a small capacity isn't
// starved by a few lingering packets.
func maxLedgerSpan(capacity int) int { return 2*capacity + 4096 }

func (l *packetLedger) len() int { return l.count }

func (l *packetLedger) slot(number uint64) *ledgerSlot {
	return &l.slots[(l.head+int(number-l.base))&(len(l.slots)-1)]
}

// ringCount is how many packets the ring holds.
func (l *packetLedger) ringCount() int { return l.count - len(l.old) }

// oldIndex returns where number is or would go in old.
func (l *packetLedger) oldIndex(number uint64) (int, bool) {
	return slices.BinarySearchFunc(l.old, number, func(s ledgerSlot, n uint64) int { return cmp.Compare(s.packet.Number, n) })
}

// get returns number's slot if the packet is tracked, or nil. The slot is
// valid until the ledger next changes.
func (l *packetLedger) get(number uint64) *ledgerSlot {
	if len(l.old) != 0 && (l.ringCount() == 0 || number < l.base) {
		if i, ok := l.oldIndex(number); ok {
			return &l.old[i]
		}
		return nil
	}
	if l.ringCount() == 0 || number < l.base || number-l.base >= uint64(l.span) {
		return nil
	}
	if s := l.slot(number); s.present {
		return s
	}
	return nil
}

// packet returns number's packet if it is tracked.
func (l *packetLedger) packet(number uint64) (Packet, bool) {
	if s := l.get(number); s != nil {
		return s.packet, true
	}
	return Packet{}, false
}

// add tracks p, numbered above every packet tracked, and returns its slot.
// A ring that would span more than limit slots spills its oldest packets.
func (l *packetLedger) add(p *Packet, limit int) *ledgerSlot {
	if l.ringCount() == 0 {
		l.head, l.base, l.span = 0, p.Number, 0
	}
	for l.ringCount() != 0 && p.Number-l.base >= uint64(limit) {
		l.spill()
	}
	if l.ringCount() == 0 {
		l.head, l.base, l.span = 0, p.Number, 0
	}
	need := int(p.Number-l.base) + 1
	if need > len(l.slots) {
		l.resize(need)
	}
	for l.span < need-1 {
		*l.slot(l.base + uint64(l.span)) = ledgerSlot{}
		l.span++
	}
	l.span = need
	s := l.slot(p.Number)
	*s = ledgerSlot{packet: *p, present: true}
	l.count++
	return s
}

// fit shrinks the ring to what it spans, and drops an empty one.
func (l *packetLedger) fit() {
	if l.ringCount() == 0 {
		l.slots = nil
	} else if len(l.slots) > minLedgerSlots && 2*l.span <= len(l.slots) {
		l.resize(l.span)
	}
}

// resize gives the ring the least room for need slots from base, at least
// its span, keeping their order.
func (l *packetLedger) resize(need int) {
	size := minLedgerSlots
	for size < need {
		size *= 2
	}
	slots := make([]ledgerSlot, size)
	for i := range l.span {
		slots[i] = l.slots[(l.head+i)&(len(l.slots)-1)]
	}
	l.slots, l.head = slots, 0
}

// spill moves the ring's oldest packet to old.
func (l *packetLedger) spill() {
	l.old = append(l.old, l.slots[l.head])
	l.slots[l.head] = ledgerSlot{}
	l.trim()
}

// remove stops tracking number, which must be tracked.
func (l *packetLedger) remove(number uint64) {
	if len(l.old) != 0 && (l.ringCount() == 0 || number < l.base) {
		i, _ := l.oldIndex(number)
		if i == 0 {
			// Oldest first, as they're usually drained: advance rather than
			// shift the rest, which would make draining a long spill
			// quadratic.
			l.old[0] = ledgerSlot{}
			l.old = l.old[1:]
		} else {
			l.old = slices.Delete(l.old, i, i+1)
		}
		l.count--
		if len(l.old) == 0 {
			l.old = nil
		}
		return
	}
	*l.slot(number) = ledgerSlot{}
	l.count--
	l.trim()
}

// trim drops the empty slots at the ring's front, once a packet has left
// it, and lets go of a large ring left empty.
func (l *packetLedger) trim() {
	if l.ringCount() == 0 {
		l.head, l.span = 0, 0
		if len(l.slots) > idleLedgerSlots {
			l.slots = nil
		}
		return
	}
	for !l.slots[l.head].present {
		l.head = (l.head + 1) & (len(l.slots) - 1)
		l.base++
		l.span--
	}
}

// first returns the oldest tracked packet's number.
func (l *packetLedger) first() (uint64, bool) {
	if len(l.old) != 0 {
		return l.old[0].packet.Number, true
	}
	return l.base, l.count != 0
}

// after returns the number of the oldest tracked packet above number.
func (l *packetLedger) after(number uint64) (uint64, bool) {
	if len(l.old) != 0 {
		if i, _ := l.oldIndex(number + 1); i < len(l.old) {
			return l.old[i].packet.Number, true
		}
	}
	if l.ringCount() == 0 {
		return 0, false
	}
	next := max(number+1, l.base)
	end := l.base + uint64(l.span)
	for ; next < end; next++ {
		if l.slot(next).present {
			return next, true
		}
	}
	return 0, false
}

// newestEliciting returns the newest tracked ack-eliciting packet's slot, or
// nil. It drops the empty slots at the ring's end, so repeating it as the
// newest packets are cancelled doesn't walk them again.
func (l *packetLedger) newestEliciting() *ledgerSlot {
	if l.ringCount() != 0 {
		for !l.slot(l.base + uint64(l.span-1)).present {
			l.span--
		}
		for i := l.span; i > 0; i-- {
			if s := l.slot(l.base + uint64(i-1)); s.present && s.packet.AckEliciting {
				return s
			}
		}
	}
	for i := len(l.old) - 1; i >= 0; i-- {
		if s := &l.old[i]; s.packet.AckEliciting {
			return s
		}
	}
	return nil
}
