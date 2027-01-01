package recovery

import (
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

type Space uint8

const (
	Initial Space = iota
	Handshake
	Application
)

var ErrACK = errors.New("quic: ACK acknowledges an unsent packet or has invalid ranges")
var ErrCapacity = errors.New("quic: sent packet recovery capacity exceeded")

type Packet struct {
	ECN                    ECNMark // outgoing IP marking; zero means Not-ECT
	Number                 uint64
	SentAt                 time.Time
	Bytes                  int
	AckEliciting, InFlight bool
	MTUProbe               bool // dedicated padded size probe; loss is not congestion evidence
	EarlyData              bool // a 0-RTT packet, for qlog: it shares the application space
	// Delivery is set by Sent.OnSent for in-flight packets.
	Delivery DeliveryState
}
type Events struct {
	Acked, Lost []Packet
	// RecoveredPackets and RecoveredBytes report newly ACKed transmissions
	// previously declared lost, within the bounded congestion-history horizon.
	// They do not re-enter Acked or change bytes in flight. Discarded/evicted
	// history cannot produce corrections; duplicate ACKs report zero.
	RecoveredPackets, RecoveredBytes uint64
	// NewlyECT includes late ACKs of packets already declared lost, exactly once.
	NewlyECT [2]uint64
	// ECN is checked only after ACK range and ACK-of-unsent validation.
	// Failure disables marking; it is not a connection-level ACK error.
	ECN ECNFeedbackResult
	// ECNCongestion identifies a validated CE increase with a send timestamp
	// from the current network path, suitable for congestion recovery epochs.
	ECNCongestion bool
	ECNSentAt     time.Time
	// Rate is the delivery rate the ACK measured.
	Rate RateSample
}
type packetSpace struct {
	ecnFeedback ECNFeedback
	ecnSent     [2]uint64
	ecnPending  map[uint64]ecnTransmission
	// ecnPending's numbers whose packets recovery no longer tracks, in two
	// sets because each fills in ascending order: ecnLost, marks of packets
	// declared lost (oldest first) or abandoned at a path change (all older
	// than any sent after); ecnDropped, marks of pure ACKs evicted from a full
	// ledger (oldest first) or never tracked, which happens only while it
	// holds no pure ACK, so after every earlier eviction.
	ecnLost, ecnDropped numberSet
	ecnReclaimable      bool // a packet with ECN evidence left the ledger since the last reclaim
	ecnInLedger         int  // ledger slots holding evidence (ledgerSlot.ecnHeld)
	// ECN feedback attributed to the current network path. At a path
	// change, ecnBase records the cumulative counts reported so far and
	// ecnOld the marked packets sent before it that no count has reported
	// yet. Any later report, ECT or CE, may be one of those, whatever ACK
	// ranges, reordering or reclaimed evidence say, so the path is credited
	// only with ECT and CE beyond ecnOld since the change; ecnCredited is
	// what it has been credited so far. At worst the new path's own first
	// reports go uncredited, which can leave it without ECN, the safe
	// outcome. Before any path change all feedback is the path's.
	ecnBase           [3]uint64
	ecnOld            uint64
	ecnCredited       [2]uint64       // ECT, CE
	ackOnly           packetOrder     // the pure ACKs in ledger, oldest first
	ledger            packetLedger    // the tracked packets, by number and so in send order
	eliciting         int             // ack-eliciting packets in ledger
	rejected          rejectedNumbers // locally rejected packets; never ACKable
	skipped           []uint64        // the latest skipped packet numbers, ascending; never ACKable
	detached          detachedNumbers // numbers of packets sent to other addresses; ACKable
	next              uint64
	largestAcked      uint64
	hasAck            bool
	lossTime          time.Time
	lastEliciting     time.Time
	previousEliciting time.Time // timestamp before the latest eliciting commit
	departedEliciting time.Time // of the newest ack-eliciting packet acknowledged, lost or evicted
}

// Sent tracks packets, not frame delivery. Multiple packet transmissions can
// carry the same CRYPTO/STREAM data; frame retirement belongs to the engine.
// Instances represent one path; packet-number spaces share RTT estimates.
type Sent struct {
	// ecnChecks counts this Sent's checkECNEvidence calls: a large ledger is
	// walked only every 32nd, which keeps the suite's long transfers quick.
	// Per Sent, so each ledger's sampling is the same however tests are
	// scheduled. Only tests turn the check on.
	ecnChecks     uint64
	ecnTestUntil  time.Time
	ecnPath       ECNPath
	ecnRejection  ecnRejection
	history       congestionHistory
	rate          deliveryRate
	RTT           RTT
	spaces        [3]packetSpace
	BytesInFlight uint64
	capacity      int
	batch         batchCheckpoint // the application space before a GSO batch (batch_rollback.go)
}

func NewSent(capacity int) (*Sent, error) {
	if capacity < 1 || capacity > 65536 {
		return nil, errors.New("quic: invalid sent packet capacity")
	}
	// Each space's maps are made when it first tracks a packet: a space a
	// connection never uses, or no longer does, holds none.
	return &Sent{RTT: NewRTT(), capacity: capacity, history: congestionHistory{capacity: 6 * capacity}}, nil
}

// LargestAcked returns the largest packet number the peer has acknowledged.
func (r *Sent) LargestAcked(space Space) (uint64, bool) {
	s := &r.spaces[space]
	return s.largestAcked, s.hasAck
}

// SentAt reports when packet number in space was sent, if it is tracked.
func (r *Sent) SentAt(space Space, number uint64) (time.Time, bool) {
	if s := r.spaces[space].ledger.get(number); s != nil {
		return s.packet.SentAt, true
	}
	return time.Time{}, false
}

func (r *Sent) CanTrack(space Space) bool {
	return space <= Application && r.spaces[space].ledger.len() < r.capacity
}

// Outstanding is the number of packets in space's ledger that can't make
// room for another: those besides pure ACKs, whose metadata is expendable.
func (r *Sent) Outstanding(space Space) int {
	if space > Application {
		return 0
	}
	s := &r.spaces[space]
	return s.ledger.len() - s.ackOnly.Len()
}

// CanRecord reserves full metadata for in-flight packets. Pure ACK history is
// expendable: forgetting a timestamp may omit an RTT sample, but never changes
// flight accounting or validation against the monotonically increasing next PN.
func (r *Sent) CanRecord(space Space, inFlight bool) bool {
	return space <= Application && (!inFlight || r.CanTrack(space) || r.spaces[space].ackOnly.Len() > 0)
}

// OnSent requires contiguous packet numbers starting at zero in each space,
// apart from those Skip and Detach consume. This makes ACK-of-unsent
// validation exact but for detached numbers, which are ACKable: one whose
// packet failed to write and wasn't rejected (RejectMigrationProbe), or one no
// longer remembered, can be acknowledged without error.
func (r *Sent) OnSent(space Space, p Packet) error {
	if verifyECNEvidence {
		defer r.checkECNEvidence()
	}
	if space > Application || p.ECN > ECT0 || p.Number > wire.MaxVarint || p.Bytes < 0 || p.Bytes > 65535 || (p.AckEliciting && !p.InFlight) || (p.MTUProbe && (space != Application || !p.AckEliciting || p.Bytes < 1200)) {
		return errors.New("quic: invalid sent packet")
	}
	s := &r.spaces[space]
	if p.Number != s.next {
		return errors.New("quic: noncontiguous packet number")
	}
	if !r.CanRecord(space, p.InFlight) || (p.ECN != NotECT && (!r.CanMarkECN(space) || s.ecnSent[p.ECN.index()] == wire.MaxVarint)) {
		return ErrCapacity
	}
	if !r.CanTrack(space) && s.ackOnly.Len() > 0 {
		old := s.ackOnly.Front().number
		evicted, _ := s.ledger.packet(old)
		r.remove(s, &evicted)
		if _, ok := s.ecnPending[old]; ok {
			s.ecnDropped.add(old)
		}
		r.history.resolve(space, old)
	}
	if p.InFlight {
		r.rate.stamp(&p, r.BytesInFlight)
	}
	// A full in-flight ledger must not prevent pure congestion feedback.
	if r.CanTrack(space) {
		slot := s.ledger.add(&p, maxLedgerSpan(r.capacity))
		if p.AckEliciting {
			s.eliciting++
		}
		if !p.InFlight {
			slot.ackNode = s.ackOnly.PushBack(p.Number)
		}
	}
	if p.ECN != NotECT {
		// The packet's own slot holds its evidence; only a packet the
		// full ledger couldn't take needs the map.
		if slot := s.ledger.get(p.Number); slot != nil {
			slot.ecnHeld = true
			s.ecnInLedger++
		} else {
			if s.ecnPending == nil {
				s.ecnPending = make(map[uint64]ecnTransmission)
			}
			s.ecnPending[p.Number] = ecnTransmission{marking: p.ECN, sentAt: p.SentAt, currentPath: true}
			s.ecnDropped.add(p.Number)
		}
		s.ecnSent[p.ECN.index()]++
	}
	if p.ECN == ECT0 {
		if r.ecnPath.State() == ECNTesting && r.ecnPath.count == 0 {
			r.ecnTestUntil = p.SentAt.Add(multiply(r.RTT.PTO(false, false, 0, 0), 3))
		}
		r.ecnPath.Sent(space, p.Number)
	}
	r.history.sent(space, &p, r.RTT.Sampled)
	if s.ledger.get(p.Number) == nil {
		// A pure ACK sent while the ledger is full of packets in flight:
		// nothing will ACK or lose it, so settle its record now, as when
		// one is evicted.
		r.history.resolve(space, p.Number)
	}
	s.next++
	if p.AckEliciting {
		s.previousEliciting = s.lastEliciting
		s.lastEliciting = p.SentAt
	}
	if p.InFlight {
		r.BytesInFlight += uint64(p.Bytes)
	}
	return nil
}

// maxSkipped is how many skipped packet numbers a space remembers. Skips
// grow sparser as a connection ages, so the latest few span many packets.
const maxSkipped = 4

// Skip consumes the next application packet number without sending a packet
// with it. A peer that acknowledges it is acknowledging a packet it never
// received, the optimistic ACK of RFC 9000 Section 21.4, and its ACK fails
// with ErrACK. Only the latest maxSkipped numbers are remembered.
func (r *Sent) Skip(space Space) (uint64, error) {
	if space != Application {
		return 0, errors.New("quic: packet numbers are skipped only in the application space")
	}
	s := &r.spaces[space]
	if s.next+1 >= wire.MaxVarint {
		return 0, errors.New("quic: no packet number left to skip")
	}
	if len(s.skipped) == maxSkipped {
		s.skipped = append(s.skipped[:0], s.skipped[1:]...)
	}
	s.skipped = append(s.skipped, s.next)
	s.next++
	return s.next - 1, nil
}

// Detach consumes the next application packet number for a packet that goes
// to an address other than the path's: a migration's probe of a new address,
// or RFC 9000 Section 9.3.3's challenge of the one a peer left. The peer may
// acknowledge it, but recovery keeps no record of it: it is neither in flight
// nor ack-eliciting, gives no RTT sample, and stays out of the reordering
// gap, as a skipped number does, so the path's own packets are judged by the
// path's own packets alone.
func (r *Sent) Detach(space Space) (uint64, error) {
	if space != Application {
		return 0, errors.New("quic: packet numbers are detached only in the application space")
	}
	s := &r.spaces[space]
	if s.next+1 >= wire.MaxVarint {
		return 0, errors.New("quic: no packet number left to detach")
	}
	first, ok := s.ledger.first()
	if !ok {
		first = s.next
	}
	s.detached.forgetBelow(first)
	s.detached.add(s.next)
	s.next++
	return s.next - 1, nil
}

// Skipped returns the skipped packet numbers space still remembers,
// ascending.
func (r *Sent) Skipped(space Space) []uint64 {
	if space > Application {
		return nil
	}
	return slices.Clone(r.spaces[space].skipped)
}

// skippedBetween counts the skipped and detached packet numbers strictly
// between lo and hi: numbers that no packet of the path sent after lo
// carries.
func (s *packetSpace) skippedBetween(lo, hi uint64) uint64 {
	var n uint64
	for _, pn := range s.skipped {
		if lo < pn && pn < hi {
			n++
		}
	}
	return n + s.detached.between(lo, hi)
}

// ackCursor reports whether f acknowledges each packet number of an
// ascending sequence, advancing through f's ranges as the numbers grow.
func ackCursor(f wire.AckFrame) func(uint64) bool {
	i := len(f.Ranges) - 1
	return func(pn uint64) bool {
		for i >= 0 && f.Ranges[i].Largest < pn {
			i--
		}
		return i >= 0 && f.Ranges[i].Smallest <= pn
	}
}

func validACK(f wire.AckFrame) bool {
	if len(f.Ranges) == 0 {
		return false
	}
	for i, a := range f.Ranges {
		if a.Smallest > a.Largest || a.Largest > wire.MaxVarint {
			return false
		}
		if i > 0 && f.Ranges[i-1].Smallest < a.Largest+2 {
			return false
		}
	}
	return true
}

// p may be the ledger slot's own packet, which removing it clears, so its
// fields are read first.
func (r *Sent) remove(s *packetSpace, p *Packet) {
	number, eliciting, inFlight, bytes := p.Number, p.AckEliciting, p.InFlight, p.Bytes
	sentAt := p.SentAt
	if slot := s.ledger.get(number); slot != nil {
		if slot.ackNode != nil {
			s.ackOnly.Remove(slot.ackNode)
		}
		// Evidence still held here belongs to a packet leaving without an
		// ACK (lost, evicted, abandoned, cancelled): it moves to the map,
		// for a late ACK. An acknowledged packet's was consumed first.
		if s.ecnSpill(slot, number) {
			s.ecnReclaimable = true
		}
		s.ledger.remove(number)
	} else if _, ok := s.ecnPending[number]; ok {
		s.ecnReclaimable = true
	}
	if eliciting {
		s.eliciting--
		if sentAt.After(s.departedEliciting) {
			s.departedEliciting = sentAt
		}
	}
	if inFlight {
		r.BytesInFlight -= uint64(bytes)
	}
}

// removeUnsent is remove for a packet that never left.
func (r *Sent) removeUnsent(s *packetSpace, p *Packet) {
	departed := s.departedEliciting
	r.remove(s, p)
	s.departedEliciting = departed
}

// OnACK samples only the ACK frame's largest newly acknowledged packet and
// only when some newly acknowledged packet was ack-eliciting (RFC 9002 5.1).
// It returns newly acknowledged and newly lost transmissions exactly once.
func (r *Sent) OnACK(space Space, f wire.AckFrame, now time.Time, delay, maxDelay time.Duration, confirmed bool) (Events, error) {
	return r.OnACKInto(nil, space, f, now, delay, maxDelay, confirmed)
}

// OnACKInto is OnACK appending newly acknowledged packets to acked[:0], so a
// caller that consumes them before its next ACK can reuse one buffer: an ACK
// during a bulk transfer acknowledges many packets, and a new slice each time
// was most of a sender's allocation. The returned Acked aliases acked.
func (r *Sent) OnACKInto(acked []Packet, space Space, f wire.AckFrame, now time.Time, delay, maxDelay time.Duration, confirmed bool) (Events, error) {
	if verifyECNEvidence {
		defer r.checkECNEvidence()
	}
	events := Events{Acked: acked[:0]}
	if space > Application || !validACK(f) {
		return events, ErrACK
	}
	s := &r.spaces[space]
	if s.rejected.acknowledgedBy(f) {
		return events, ErrACK
	}
	for _, pn := range s.skipped {
		if f.Acknowledges(pn) {
			return events, ErrACK
		}
	}
	largest := f.Ranges[0].Largest
	if largest >= s.next {
		return events, ErrACK
	}
	largestPacket, largestNew := s.ledger.packet(largest)
	// Loss detection judges the path's packets by the path's: a detached
	// number, sent to another address, may be the largest acknowledged
	// without being a packet the path sent after any of them.
	pathLargest, havePathLargest := s.largestPathAcked(f)
	// Send order is ascending, so the walk visits only packets at or below
	// the largest acknowledged: the newly acknowledged ones and the few
	// unacknowledged among them, which loss detection then settles. A
	// cumulative ACK costs what it newly acknowledges, not the width of its
	// ranges or the packets in flight.
	acks := ackCursor(f)
	for pn, ok := s.ledger.first(); ok && pn <= largest; pn, ok = s.ledger.after(pn) {
		if acks(pn) {
			events.Acked = append(events.Acked, s.ledger.get(pn).packet)
		}
	}
	var marked newestMarked
	events.NewlyECT, marked = s.ackECN(f, events.Acked)
	events.ECN = s.ecnFeedback.Check(largest, f.ECN, s.ecnSent, events.NewlyECT)
	path := s.pathECN(events.ECN)
	r.ecnPath.ACK(space, f, path)
	if path.Failed {
		r.ecnRejection = ecnRejection{} // failed in its own right: nothing to undo
	}
	// Congestion for NewReno's recovery epoch, under the gates BBR's marks
	// have: only this path's share, and only once the path has passed
	// validation, so a path remarking every probe CE fails before it halves
	// the window.
	if path.CE > 0 && r.ecnPath.State() == ECNCapable {
		// By the newest of the path's packets this ACK tells of: one still
		// tracked, or a marked one that no longer is.
		if n := len(events.Acked); n > 0 && (!marked.ok || events.Acked[n-1].Number >= marked.number) {
			events.ECNCongestion = true
			events.ECNSentAt = events.Acked[n-1].SentAt
		} else if marked.ok {
			events.ECNCongestion = true
			events.ECNSentAt = marked.sentAt
		}
	}
	events.RecoveredPackets, events.RecoveredBytes = r.history.ack(space, f, events.Acked)
	eliciting := false
	var sampler rateSampler
	// By index: Packet is large, and a copy per packet per step showed in
	// profiles. The sampler keeps a pointer into Acked, which nothing
	// appends to before the sample is taken.
	for i := range events.Acked {
		p := &events.Acked[i]
		r.rate.acked(&sampler, p, now)
		eliciting = eliciting || p.AckEliciting
		r.remove(s, p)
	}
	if largestNew && eliciting {
		if space != Application {
			delay = 0
		}
		r.RTT.Update(now.Sub(largestPacket.SentAt), delay, maxDelay, confirmed)
	}
	if havePathLargest && (!s.hasAck || pathLargest > s.largestAcked) {
		s.largestAcked = pathLargest
		s.hasAck = true
	}
	events.Lost = r.DetectLoss(space, now)
	// Validated marks on this path, attributed to this ledger's newly
	// acknowledged ECT-marked, in-flight packets; ECNCongestion additionally
	// needs a send time for NewReno's recovery epoch. Only marks on a path
	// that has passed ECN validation count, as quic-go has it, so a path that
	// remarks every probe CE fails before its marks reach the controller.
	// Only application data counts: a marked datagram of coalesced handshake
	// packets would otherwise count once per packet number space.
	if path.CE > 0 && space == Application && r.ecnPath.State() == ECNCapable {
		var marked, bytes uint64
		for i := range events.Acked {
			p := &events.Acked[i]
			if p.InFlight && p.ECN != NotECT {
				marked++
				bytes += uint64(p.Bytes)
			}
		}
		r.rate.marked(&sampler, path.CE, bytes, marked)
	}
	// After loss detection and CE, so the sample counts this ACK's.
	events.Rate = r.rate.sample(&sampler, now, r.RTT.Minimum, r.RTT.Sampled)
	// The delay is the largest packet's. The sample's is another if the
	// largest was not in flight, and how long that one was held isn't known.
	if largestNew && space == Application && sampler.have && sampler.newest.Number == largest {
		events.Rate.ACKDelay = max(min(delay, maxDelay, maxSampleACKDelay), 0)
	}
	return events, nil
}

// DetectLoss implements packet threshold 3 and time threshold 9/8, and records
// the next time-threshold deadline. Unacknowledged tail packets require PTO;
// elapsed time alone never marks them lost without a later acknowledged packet.
// It visits packets oldest first and stops at the first one not lost: every
// later one is both nearer the largest acknowledged and sent no earlier, so
// neither threshold can declare it lost either, and the first one's deadline
// is the earliest. Send times come from the owner's clock and don't go back;
// if they did, a later packet's time-threshold loss would wait, at most by
// the regression, for the earlier packet's deadline.
func (r *Sent) DetectLoss(space Space, now time.Time) []Packet {
	if verifyECNEvidence {
		defer r.checkECNEvidence()
	}
	if space > Application {
		return nil
	}
	s := &r.spaces[space]
	s.lossTime = time.Time{}
	if !s.hasAck {
		return nil
	}
	var lost []Packet
	delay := r.RTT.LossDelay()
	for pn, ok := s.ledger.first(); ok && pn < s.largestAcked; {
		next, more := s.ledger.after(pn)
		p := s.ledger.get(pn).packet
		at := p.SentAt.Add(delay)
		// Merged detached ranges can take in skipped or rejected numbers, so
		// the counts may overlap: never go below zero.
		gap := s.largestAcked - p.Number
		gap -= min(gap, s.skippedBetween(p.Number, s.largestAcked))
		if gap >= 3 {
			gap -= min(gap, s.rejected.between(p.Number, s.largestAcked))
		}
		if gap < 3 && at.After(now) {
			s.lossTime = at
			break
		}
		lost = append(lost, p)
		r.remove(s, &p)
		if _, ok := s.ecnPending[p.Number]; ok {
			s.ecnLost.add(p.Number)
		}
		pn, ok = next, more
	}
	for _, p := range lost {
		r.ecnPath.Lost(space, p.Number)
		// A lost MTU probe shows the path is smaller, not congested.
		if p.InFlight && !p.MTUProbe {
			r.rate.lost += uint64(p.Bytes)
		}
	}
	r.history.lost(space, lost)
	return lost
}
func (r *Sent) LossTime() (time.Time, Space, bool) {
	var at time.Time
	var space Space
	// By index: ranging over the values would copy each space, hundreds of
	// bytes, every time a timer is armed.
	for i := range r.spaces {
		if lossTime := r.spaces[i].lossTime; !lossTime.IsZero() && (at.IsZero() || lossTime.Before(at)) {
			at = lossTime
			space = Space(i)
		}
	}
	return at, space, !at.IsZero()
}

// Discard removes a space's recovery state without treating its packets as loss.
// It is called at the encryption-level retirement milestone.
func (r *Sent) Discard(space Space) {
	if verifyECNEvidence {
		defer r.checkECNEvidence()
	}
	if space > Application {
		return
	}
	r.history.discard(space)
	s := &r.spaces[space]
	// Drop the marking evidence first: removing each packet would otherwise
	// file its mark as untracked, in map order, only to discard it.
	s.ecnDropLedger()
	s.ecnPending = nil
	s.ecnLost.clear()
	s.ecnDropped.clear()
	for pn, ok := s.ledger.first(); ok; {
		next, more := s.ledger.after(pn)
		r.remove(s, &s.ledger.get(pn).packet)
		pn, ok = next, more
	}
	// An Initial or Handshake space never sends again: don't keep its ring.
	s.ledger = packetLedger{}
	s.lossTime = time.Time{}
	for i := r.ecnPath.count - 1; i >= 0; i-- {
		probe := r.ecnPath.probes[i]
		if probe.space == space {
			r.ecnPath.forget(space, probe.number)
		}
	}
	s.ecnFeedback = ECNFeedback{}
	s.ecnSent = [2]uint64{}
}

// ReleaseSpare lets go of storage kept only for reuse, and shrinks the rings
// to what they hold, for a connection that has gone quiet. No packet, sample
// or timer changes.
func (r *Sent) ReleaseSpare() {
	for i := range r.spaces {
		r.spaces[i].ledger.fit()
		r.history.index[i].fit()
	}
	r.history.releaseFree()
}

// ResetForRetry forgets recovery evidence and timers but preserves packet-number
// continuity. A Retry is not an acknowledgment of any individual packet.
func (r *Sent) ResetForRetry() {
	previousECN, rejection := r.ecnPath.State(), r.ecnRejection
	var rejected [3]rejectedNumbers
	var skipped [3][]uint64
	var detached [3]detachedNumbers
	var next [3]uint64
	for i := range r.spaces {
		next[i] = r.spaces[i].next
		rejected[i] = r.spaces[i].rejected
		skipped[i] = r.spaces[i].skipped
		detached[i] = r.spaces[i].detached
	}
	fresh, _ := NewSent(r.capacity)
	*r = *fresh
	if previousECN != ECNDisabled {
		r.EnableECN()
	}
	if previousECN == ECNFailed {
		r.ecnPath.state = ECNFailed
		if rejection.end != 0 {
			rejection.state = ECNTesting // undone, it leaves a path not tested yet
			r.ecnRejection = rejection
		}
	}
	for i := range r.spaces {
		r.spaces[i].next = next[i]
		r.spaces[i].rejected = rejected[i]
		r.spaces[i].skipped = skipped[i]
		r.spaces[i].detached = detached[i]
	}
}

// Abandon returns retained outstanding transmissions as lost and releases their
// recovery metadata. Unlike key discard, the owner must recover reliable frame
// data on another path. Packet-number continuity is never reset by this method.
func (r *Sent) Abandon(space Space) []Packet {
	if space > Application {
		return nil
	}
	ledger := &r.spaces[space].ledger
	lost := make([]Packet, 0, ledger.len())
	for pn, ok := ledger.first(); ok; pn, ok = ledger.after(pn) {
		lost = append(lost, ledger.get(pn).packet) // ascending already
	}
	r.Discard(space)
	return lost
}

// Forget stops tracking a packet without taking its silence as evidence of
// loss, congestion or ECN trouble. A late ACK of it is no progress, but its ECN
// counts are still checked, and losses before and after it are no single run of
// them, as it may have arrived between.
func (r *Sent) Forget(space Space, number uint64) {
	if verifyECNEvidence {
		defer r.checkECNEvidence()
	}
	if space > Application {
		return
	}
	s := &r.spaces[space]
	p, ok := s.ledger.packet(number)
	if !ok {
		return
	}
	r.ecnPath.forget(space, number)
	r.remove(s, &p)
	if _, ok := s.ecnPending[number]; ok {
		s.ecnDropped.add(number)
	}
	r.history.drop(space, number)
}

// ForgetBefore forgets packets sent before cutoff, oldest first, for which drop
// returns true, and never the newest keep in flight. It returns the last one it
// forgot.
func (r *Sent) ForgetBefore(space Space, cutoff time.Time, keep int, drop func(number uint64) bool) (last uint64, ok bool) {
	if space > Application {
		return 0, false
	}
	s := &r.spaces[space]
	left := r.Outstanding(space)
	for pn, more := s.ledger.first(); more; pn, more = s.ledger.after(pn) {
		p := &s.ledger.get(pn).packet
		if !p.SentAt.Before(cutoff) || p.InFlight && left <= keep {
			break
		}
		if p.InFlight {
			left--
		}
		if drop(pn) {
			r.Forget(space, pn)
			last, ok = pn, true
		}
	}
	return last, ok
}

// ResetForPathChange starts a new network recovery context after migration.
// Outstanding transmissions are returned for retransmission by the frame owner;
// they are not congestion-loss events. Packet-number continuity and ACK-of-unsent
// validation are retained. Late ACKs for old packets cannot provide RTT samples,
// flight accounting, or congestion events in the new context.
func (r *Sent) ResetForPathChange() [3][]Packet {
	if verifyECNEvidence {
		defer r.checkECNEvidence()
	}
	var outstanding [3][]Packet
	// The receiver does not reset cumulative ECN counts when this path changes.
	// Keep marking evidence for late ACKs, independently of flight/RTT history.
	var ecnFeedback [3]ECNFeedback
	var ecnSent [3][2]uint64
	var ecnPending [3]map[uint64]ecnTransmission
	var ecnAttribution [3]packetSpace
	for i := range r.spaces {
		r.spaces[i].changePathECN()
		r.spaces[i].ecnSpillAll() // all evidence in the map, as below expects
		for pn, evidence := range r.spaces[i].ecnPending {
			evidence.currentPath = false
			r.spaces[i].ecnPending[pn] = evidence
		}
		ecnFeedback[i] = r.spaces[i].ecnFeedback
		ecnSent[i], ecnPending[i] = r.spaces[i].ecnSent, r.spaces[i].ecnPending
		ecnAttribution[i] = packetSpace{ecnBase: r.spaces[i].ecnBase, ecnOld: r.spaces[i].ecnOld}
		outstanding[i] = r.Abandon(Space(i))
	}
	r.ResetForRetry()
	for i := range r.spaces {
		r.spaces[i].ecnFeedback = ecnFeedback[i]
		r.spaces[i].ecnSent, r.spaces[i].ecnPending = ecnSent[i], ecnPending[i]
		// Every retained mark is now of a packet recovery no longer tracks.
		for _, pn := range slices.Sorted(maps.Keys(ecnPending[i])) {
			r.spaces[i].ecnLost.add(pn)
		}
		r.spaces[i].ecnBase, r.spaces[i].ecnOld = ecnAttribution[i].ecnBase, ecnAttribution[i].ecnOld
	}
	return outstanding
}

// RejectMTUProbe cancels the latest committed application packet after a local
// EMSGSIZE rejection. The owner must call it synchronously before another send
// or receive. It preserves the packet number and rejects future ACKs for it.
func (r *Sent) RejectMTUProbe(number uint64) bool {
	return r.rejectLocalPacket(number, true)
}

// RejectLargePacket cancels a locally rejected oversized ordinary application
// packet under the same synchronous send-result contract as RejectMTUProbe.
func (r *Sent) RejectLargePacket(number uint64) bool {
	return r.rejectLocalPacket(number, false)
}

// RejectMigrationProbe cancels the latest application packet number, detached
// for a migration probe that was then rejected with zero bytes written: an ACK
// of it is one of an unsent packet. The owner must prevent subsequent sends
// until completion. Failure requires the caller to retain its ordinary
// fatal-error policy; packet numbers are never reused.
func (r *Sent) RejectMigrationProbe(number uint64) bool {
	s := &r.spaces[Application]
	if number+1 != s.next || !s.detached.removeLast(number) {
		return false
	}
	s.makeRejectionRoom(1, r.capacity)
	s.rejected.add(number, number)
	return true
}

func (r *Sent) rejectLocalPacket(number uint64, probe bool) bool {
	if verifyECNEvidence {
		defer r.checkECNEvidence()
	}
	s := &r.spaces[Application]
	p, ok := s.ledger.packet(number)
	if !ok || p.MTUProbe != probe || !p.AckEliciting || !p.InFlight || (!probe && p.Bytes <= 1200) || number+1 != s.next {
		return false
	}
	s.makeRejectionRoom(1, r.capacity)
	s.rejected.add(number, number)
	if marking, ok := s.ecnGet(number); ok {
		s.ecnSent[marking.marking.index()]--
		r.ecnPath.forget(Application, number)
		s.ecnDelete(number)
	}
	r.removeUnsent(s, &p)
	if e := r.history.lookup(transmissionID{Application, number}); e != nil {
		r.history.forget(e)
	}
	s.lastEliciting = s.previousEliciting
	r.undoECNRejection(number, number+1)
	// The newest packet cannot contribute to lossTime: no larger packet has
	// been acknowledged before this synchronous send-result callback.
	return true
}

// pathECN is the current path's share of feedback: the ECT and CE reported
// since the last path change beyond the packets sent before it that could
// account for them (see ecnBase).
func (s *packetSpace) pathECN(feedback ECNFeedbackResult) ECNFeedbackResult {
	counts := s.ecnFeedback.counts
	ect := counts[0] + counts[1] - s.ecnBase[0] - s.ecnBase[1]
	ce := counts[2] - s.ecnBase[2]
	ect, ce = ect-min(ect, s.ecnOld), ce-min(ce, s.ecnOld)
	feedback.ECT, feedback.CE = ect-s.ecnCredited[0], ce-s.ecnCredited[1]
	s.ecnCredited = [2]uint64{ect, ce}
	return feedback
}

// changePathECN starts attributing feedback to a new path (see ecnBase).
func (s *packetSpace) changePathECN() {
	counts := s.ecnFeedback.counts
	reported := counts[0] + counts[1] + counts[2]
	s.ecnBase = counts
	s.ecnOld = s.ecnSent[0] + s.ecnSent[1] - min(s.ecnSent[0]+s.ecnSent[1], reported)
	s.ecnCredited = [2]uint64{}
}
