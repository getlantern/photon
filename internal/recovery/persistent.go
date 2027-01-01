package recovery

import (
	"time"

	"github.com/getlantern/photon/internal/wire"
)

type transmissionID struct {
	space  Space
	number uint64
}
type congestionRecord struct {
	prev, next *congestionRecord
	// run, on the first and last records of a run of losses (member
	// records, below), is the run's other end; a lone member's is itself.
	// It's stale on a run's interior records, which nothing reads.
	run                *congestionRecord
	id                 transmissionID
	sent               time.Time
	eliciting, sampled bool
	state              uint8  // 0 unresolved, 1 lost, 2 acknowledged or discarded
	bytes              uint16 // validated packet size; retained for late loss corrections
}

// congestionOrder embeds ordering links in each record to avoid a second
// allocation per transmission. Records belong to exactly one history.
type congestionOrder struct {
	front, back *congestionRecord
	length      int
}

func (o *congestionOrder) Front() *congestionRecord { return o.front }
func (o *congestionOrder) Len() int                 { return o.length }
func (p *congestionRecord) Next() *congestionRecord { return p.next }
func (o *congestionOrder) PushBack(p *congestionRecord) *congestionRecord {
	p.prev = o.back
	if o.back != nil {
		o.back.next = p
	} else {
		o.front = p
	}
	o.back = p
	o.length++
	return p
}
func (o *congestionOrder) Remove(p *congestionRecord) {
	if p.prev != nil {
		p.prev.next = p.next
	} else {
		o.front = p.next
	}
	if p.next != nil {
		p.next.prev = p.prev
	} else {
		o.back = p.prev
	}
	p.prev, p.next = nil, nil
	o.length--
}

// congestionHistory preserves send ordering across packet-number spaces and
// loss callbacks. Late ACKs can split a previously lost interval. Its bounded
// horizon can conservatively omit an interval under extreme history pressure;
// forgotten packets never become evidence of persistent congestion.
type congestionHistory struct {
	order    congestionOrder
	free     *congestionRecord // records removed from order, reused by sent
	index    [3]recordRing     // each space's records, by packet number
	lostSet  [3]numberSet      // each space's lost records, which a late ACK can recover
	capacity int
	// newestLost is the latest send time of any record declared lost, and
	// lastSent the latest of any record. detect uses them to skip its scan
	// when no lost run could span long enough, unless a send time ever went
	// backwards (regressed), which the scan's barriers handle.
	newestLost, lastSent time.Time
	regressed            bool
	// maxSpan bounds every run's span from above: the time from its first
	// record's send to its last's, which is no less than the span between
	// the ack-eliciting records detect measures. A run lengthens only when
	// a record joins it (lost) or a barrier between two runs leaves the
	// history (forget), and both raise maxSpan; a late ACK splitting a run
	// or a trim shortening one leaves it high, never wrong. detect's walk
	// resets it to the exact maximum.
	maxSpan time.Duration
}

// member reports whether e is in a run of losses: lost, with an RTT sample
// behind it. Anything else in the history is a barrier between runs, as
// detect's walk treats it.
func member(e *congestionRecord) bool { return e != nil && e.state == 1 && e.sampled }

// link makes first and last a run's ends and raises maxSpan to its span.
func (h *congestionHistory) link(first, last *congestionRecord) {
	first.run, last.run = last, first
	if span := last.sent.Sub(first.sent); span > h.maxSpan {
		h.maxSpan = span
	}
}

// bounds returns the ends of the run e, a member, is in, by walking to them:
// for rebuilding the summaries, not for keeping them.
func bounds(e *congestionRecord) (first, last *congestionRecord) {
	first, last = e, e
	for member(first.prev) {
		first = first.prev
	}
	for member(last.next) {
		last = last.next
	}
	return first, last
}

// join merges e, which just became a member, with the runs on either side.
func (h *congestionHistory) join(e *congestionRecord) {
	first, last := e, e
	if member(e.prev) {
		first = e.prev.run
	}
	if member(e.next) {
		last = e.next.run
	}
	h.link(first, last)
}

// split takes e, a member about to stop being one (a late ACK), out of its
// run: e stays as a barrier, so the records on either side become runs of
// their own.
func (h *congestionHistory) split(e *congestionRecord) {
	// An end's pointer names the other end, so only an interior record
	// walks, and only back to the first: a cumulative late ACK recovers a
	// run oldest first, each record then its run's first, so it splits in
	// O(1) a record rather than rescanning what's left of the run.
	var first, last *congestionRecord
	switch {
	case !member(e.prev):
		first, last = e, e.run
	case !member(e.next):
		first, last = e.run, e
	default:
		for first = e; member(first.prev); first = first.prev {
		}
		last = first.run
	}
	if first != e {
		h.link(first, e.prev)
	}
	if last != e {
		h.link(e.next, last)
	}
}

// excise takes e, a member leaving the history, out of its run. Its
// neighbours become adjacent, so the run stays whole: only an end moving
// inward changes it, and an end's run pointer names the other end.
func (h *congestionHistory) excise(e *congestionRecord) {
	isFirst, isLast := !member(e.prev), !member(e.next)
	switch {
	case isFirst && isLast:
	case isFirst:
		h.link(e.next, e.run)
	case isLast:
		h.link(e.run, e.prev)
	}
}

// rebuild recomputes every run's ends and maxSpan from scratch.
func (h *congestionHistory) rebuild() {
	h.maxSpan = 0
	for e := h.order.Front(); e != nil; e = e.Next() {
		if member(e) && !member(e.prev) {
			_, last := bounds(e)
			h.link(e, last)
		}
	}
}

// lookup returns id's record, or nil.
func (h *congestionHistory) lookup(id transmissionID) *congestionRecord {
	return h.index[id.space].get(id.number)
}

// forget removes e from the history, and from the lost set if it was
// declared lost, without recycling it.
func (h *congestionHistory) forget(e *congestionRecord) {
	if e.state == 1 {
		h.lostSet[e.id.space].remove(e.id.number)
	}
	prev, next := e.prev, e.next
	wasMember := member(e)
	if wasMember {
		h.excise(e)
	}
	h.index[e.id.space].remove(e.id.number)
	h.order.Remove(e)
	// A barrier leaving from between two runs joins them.
	if !wasMember && member(prev) && member(next) {
		h.link(prev.run, next.run)
	}
}

func (h *congestionHistory) sent(space Space, p *Packet, sampled bool) {
	// The index spans packet numbers, so an old record left by itself, with
	// those after it dropped, has to go as well. Numbers ascend within a space,
	// from a counter; if one didn't, the history would start afresh.
	for n := h.order.Len(); n > 0 && (n >= h.capacity || !h.index[space].fits(p.Number, maxLedgerSpan(h.capacity))); n-- {
		h.removeFront()
	}
	id := transmissionID{space, p.Number}
	r := h.free
	if r != nil {
		h.free = r.next
	} else {
		r = new(congestionRecord)
	}
	*r = congestionRecord{id: id, sent: p.SentAt, eliciting: p.AckEliciting && !p.MTUProbe, sampled: sampled, bytes: uint16(p.Bytes)}
	if p.SentAt.Before(h.lastSent) {
		h.regressed = true
	} else {
		h.lastSent = p.SentAt
	}
	h.order.PushBack(r)
	h.index[space].add(p.Number, r)
}
func (h *congestionHistory) removeFront() {
	e := h.order.Front()
	h.forget(e)
	// Recycled: one record per packet sent would otherwise be garbage.
	*e = congestionRecord{next: h.free}
	h.free = e
}

// releaseFree lets go of the recycled records, one by one: a run's interior
// record can still point at one (run), which would keep those after it.
func (h *congestionHistory) releaseFree() {
	for h.free != nil {
		h.free, h.free.next = h.free.next, nil
	}
}
func (h *congestionHistory) trimAcknowledged() {
	for h.order.Front() != nil && h.order.Front().state == 2 {
		h.removeFront()
	}
}

// ack resolves the records of acked, the packets f newly acknowledges that
// recovery still tracked, and of the lost packets f covers: a late ACK
// that recovers them.
func (h *congestionHistory) ack(space Space, f wire.AckFrame, acked []Packet) (recoveredPackets, recoveredBytes uint64) {
	defer h.trimAcknowledged()
	for i := range acked {
		p := &acked[i]
		if e := h.index[space].get(p.Number); e != nil && e.state == 0 {
			e.state = 2
		}
	}
	h.lostSet[space].covered(f, func(pn uint64) bool {
		if e := h.index[space].get(pn); e != nil && e.state == 1 {
			recoveredPackets++
			recoveredBytes += uint64(e.bytes)
			if member(e) {
				h.split(e)
			}
			e.state = 2
		}
		return true
	})
	return recoveredPackets, recoveredBytes
}

// resolve marks a record that recovery dropped without an ACK or a loss, an
// expendable pure ACK it evicted, as settled: like an unresolved record, it
// interrupts any run of losses, and it no longer holds the history open.
func (h *congestionHistory) resolve(space Space, number uint64) {
	if e := h.index[space].get(number); e != nil && e.state == 0 {
		e.state = 2
	}
}

// drop is resolve for a packet recovery stops tracking. Where a settled record
// already interrupts the run there, or no older one is left, its own goes too,
// so that an outage's probes don't pile up here.
func (h *congestionHistory) drop(space Space, number uint64) {
	e := h.index[space].get(number)
	if e == nil || e.state != 0 {
		return
	}
	if e.prev != nil && e.prev.state != 2 {
		e.state = 2
		return
	}
	h.forget(e)
	*e = congestionRecord{next: h.free}
	h.free = e
}
func (h *congestionHistory) discard(space Space) {
	defer h.trimAcknowledged()
	h.lostSet[space].clear()
	for e := h.order.Front(); e != nil; e = e.Next() {
		if e.id.space == space {
			e.state = 2
		}
	}
	h.rebuild()
}
func (h *congestionHistory) lost(space Space, packets []Packet) {
	for _, p := range packets {
		if e := h.index[space].get(p.Number); e != nil && e.state != 1 {
			e.state = 1
			h.lostSet[space].add(p.Number)
			if e.sent.After(h.newestLost) {
				h.newestLost = e.sent
			}
			if member(e) {
				h.join(e)
			}
		}
	}
}
func (h *congestionHistory) detect(duration time.Duration) bool {
	// A reportable run lies between two lost records more than duration
	// apart, none sent before the oldest record held. With send times in
	// order, none can exist unless the newest loss was sent that long after
	// the history's front: then there's nothing to scan. A bulk sender's
	// front is recent, so this skips nearly every call, each of which
	// would otherwise walk every packet in flight.
	if front := h.order.Front(); front == nil || (!h.regressed && h.newestLost.Sub(front.sent) <= duration) {
		return false
	}
	// No run spans longer than maxSpan, so none can be reported: this
	// skips the walk when an old lost record pins the history's front,
	// which made the shortcut above fail on every later loss and the walk
	// cover up to the history's bound, six times the ledger's.
	if !h.regressed && h.maxSpan <= duration {
		return false
	}
	var first, previous time.Time
	var through *congestionRecord
	h.maxSpan = 0
	for e := h.order.Front(); e != nil; e = e.Next() {
		p := e
		if member(e) && !member(e.prev) {
			_, last := bounds(e)
			h.link(e, last)
		}
		// Unresolved packets and local clock regressions are conservative barriers.
		if p.state != 1 || !p.sampled || (!previous.IsZero() && p.sent.Before(previous)) {
			first = time.Time{}
		}
		previous = p.sent
		if p.state != 1 || !p.sampled || !p.eliciting {
			continue
		}
		if first.IsZero() {
			first = p.sent
			continue
		}
		if p.sent.Sub(first) > duration {
			through = e
		}
	}
	if through == nil {
		return false
	}
	// A reported interval cannot repeatedly collapse a recovering window.
	for {
		last := h.order.Front() == through
		h.removeFront()
		if last {
			break
		}
	}
	return true
}

// PersistentCongestion consumes evidence accumulated by ACK/loss processing.
// Max ACK delay applies regardless of packet-number space or confirmation;
// PTO exponential backoff is deliberately excluded (RFC 9002 section 7.6.1).
func (r *Sent) PersistentCongestion(maxACKDelay time.Duration) bool {
	duration := multiply(r.RTT.PTO(true, true, maxACKDelay, 0), 3)
	return r.history.detect(duration)
}

// recordRing indexes one space's history records by packet number, as
// packetLedger does its packets: records are added in ascending number, so
// a ring from the oldest to the newest, with nil where a number has no
// record, replaces a map insert, delete and lookups per packet. Records
// leave from the front (the history's bound, persistent-congestion
// reports) and, for a packet a write rejected, from the back.
type recordRing struct {
	slots []*congestionRecord // length a power of two
	head  int
	base  uint64
	span  int
	count int
}

func (r *recordRing) at(number uint64) **congestionRecord {
	return &r.slots[(r.head+int(number-r.base))&(len(r.slots)-1)]
}

func (r *recordRing) get(number uint64) *congestionRecord {
	if r.count == 0 || number < r.base || number-r.base >= uint64(r.span) {
		return nil
	}
	return *r.at(number)
}

// fits reports whether number is above every number indexed and within
// limit slots of the oldest.
func (r *recordRing) fits(number uint64, limit int) bool {
	if r.count == 0 {
		return true
	}
	return number >= r.base+uint64(r.span) && number-r.base < uint64(limit)
}

// add indexes e under number, above every number indexed.
func (r *recordRing) add(number uint64, e *congestionRecord) {
	if r.count == 0 {
		r.head, r.base, r.span = 0, number, 0
	}
	need := int(number-r.base) + 1
	if need > len(r.slots) {
		r.resize(need)
	}
	for r.span < need-1 {
		*r.at(r.base + uint64(r.span)) = nil
		r.span++
	}
	r.span = need
	*r.at(number) = e
	r.count++
}

// fit and resize are packetLedger's.
func (r *recordRing) fit() {
	if r.count == 0 {
		r.slots = nil
	} else if len(r.slots) > minLedgerSlots && 2*r.span <= len(r.slots) {
		r.resize(r.span)
	}
}

func (r *recordRing) resize(need int) {
	size := minLedgerSlots
	for size < need {
		size *= 2
	}
	slots := make([]*congestionRecord, size)
	for i := range r.span {
		slots[i] = r.slots[(r.head+i)&(len(r.slots)-1)]
	}
	r.slots, r.head = slots, 0
}

// remove unindexes number, if indexed.
func (r *recordRing) remove(number uint64) {
	if r.get(number) == nil {
		return
	}
	*r.at(number) = nil
	r.count--
	if r.count == 0 {
		r.head, r.span = 0, 0
		if len(r.slots) > idleLedgerSlots {
			r.slots = nil
		}
		return
	}
	for r.slots[r.head] == nil {
		r.head = (r.head + 1) & (len(r.slots) - 1)
		r.base++
		r.span--
	}
	for *r.at(r.base + uint64(r.span) - 1) == nil {
		r.span--
	}
}
