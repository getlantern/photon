package transport

import (
	"maps"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// Handshake packets share datagrams (RFC 9000 section 12.2): each datagram
// less is one less that can be lost, and the anti-amplification limit counts
// an Initial's padding. A datagram holds at most one packet of each space, in
// the order of the spaces, so a 1-RTT packet, which has no length, is last.

// cryptoOverhead is the most an Initial or Handshake packet adds to CRYPTO
// data, but for a token: 55 bytes of header with 20-byte connection IDs, the
// 16-byte tag, 11 of CRYPTO type, offset and length, and an ACK. The peer's ID
// may yet grow: it can change after a Retry.
const cryptoOverhead = 55 + 16 + 11 + ackAllowance

// ackAllowance is room for an ACK of a few ranges.
const ackAllowance = 22

// follower describes what may join a datagram after its earlier packets.
type follower struct {
	room     int  // bytes left
	admitted bool // the whole datagram already passed congestion control
	ecn      recovery.ECNMark
}

// carries reports whether f may be sent behind other packets. Path validation
// has its own datagram, with its own padding.
func (*follower) carries(f wire.Frame) bool {
	switch f.(type) {
	case wire.PathChallengeFrame, wire.PathResponseFrame:
		return false
	}
	return true
}

// followers builds the packets to send after one of space in its datagram.
func (c *Conn) followers(space int, follow *follower, now time.Time) ([]byte, *ecnCommit, error) {
	storage := c.sealStorage
	c.sealStorage = nil // the packet they follow is sealed there
	rest, err := c.nextSpacePacket(space+1, follow, now)
	c.sealStorage = storage
	if err != nil || len(rest) == 0 {
		return nil, nil, err
	}
	also := c.datagramECNCommit
	return rest, &also, nil
}

// padInitial pads the Initial packet pn to size bytes and returns its header
// and payload.
func (c *Conn) padInitial(payload []byte, pn uint64, size int) ([]byte, []byte, error) {
	header, err := c.makeHeader(initialSpace, pn, len(payload)+16)
	if err != nil {
		return nil, nil, err
	}
	if need := size - len(header) - len(payload) - 16; need > 0 {
		payload = append(payload, make([]byte, need)...)
		header, err = c.makeHeader(initialSpace, pn, len(payload)+16)
	}
	return header, payload, err
}

// cryptoChunk is how much handshake data one packet of space carries, below one
// if a token leaves no room for any. A token that nearly fills the packet leaves
// what fits without an ACK or a longer connection ID: splitQueuedCrypto cuts it
// again if the ID grows.
func (c *Conn) cryptoChunk(space int) (int, error) {
	size := minimumQUICMTU - cryptoOverhead
	if space != initialSpace {
		return size, nil
	}
	if size -= len(c.retryToken); size >= 64 {
		return size, nil
	}
	limit := c.basePacketPayloadLimit()
	header, err := c.makeHeader(space, 0, limit)
	return limit - len(header) - 16 - 11, err
}

// splitQueuedCrypto cuts the first queued Initial data to what a packet now
// carries. Beside a long token, it may have been cut for a shorter connection
// ID than the server then chose. An ACK for the uncut data is ignored, so its
// pieces may be sent needlessly.
func (c *Conn) splitQueuedCrypto() error {
	s := &c.spaces[initialSpace]
	item := s.queue[0]
	f, ok := item.frame.(wire.CryptoFrame)
	if !ok || len(c.retryToken) == 0 {
		return nil
	}
	chunk, err := c.cryptoChunk(initialSpace)
	if err != nil || chunk < 1 || len(f.Data) <= chunk {
		return err
	}
	item.acked, item.queued = true, false
	pieces := make([]*sendItem, 0, (len(f.Data)+chunk-1)/chunk+len(s.queue)-1)
	for offset := 0; offset < len(f.Data); offset += chunk {
		data := f.Data[offset:min(offset+chunk, len(f.Data))]
		piece := &sendItem{frame: wire.CryptoFrame{Offset: f.Offset + uint64(offset), Data: data}, queued: true, transmitted: item.transmitted}
		piece.bytes = len(data)
		if offset == 0 {
			piece.bytes = item.bytes - len(f.Data) + len(data)
		}
		pieces = append(pieces, piece)
	}
	pieces = append(pieces, s.queue[1:]...)
	s.queue = nil
	s.appendQueue(pieces...)
	return nil
}

// probing reports whether space's next ack-eliciting packet is a PTO probe,
// which congestion control and pacing must not hold back. The last probe is kept
// for a space still owed one, unless both spaces' packets share its datagram.
func (c *Conn) probing(space int) bool {
	if space == applicationSpace {
		// A PTO's second probe waits while the packet size is checked again.
		return c.probeAllowance || c.spaces[space].extraProbe && !c.baseMTUNeedsValidation
	}
	if c.handshakeProbes == 1 && c.probeOwed[handshakeSpace-space] && c.queuedHandshakeItem(handshakeSpace-space) != nil {
		_, together := c.probeOrder(c.nextHandshakeItem(initialSpace), c.nextHandshakeItem(handshakeSpace), 0)
		return together
	}
	return c.handshakeProbes > 0
}

// endProbing drops what is left of a handshake PTO once space needs no more,
// unless the other space is still owed a probe.
func (c *Conn) endProbing(space int) {
	c.probeOwed[space] = false
	if !c.probeOwed[handshakeSpace-space] {
		c.handshakeProbes = 0
	}
}

// initialPacketSize is the size to pad an Initial's datagram to, after used
// bytes of the address's credit: the usual one, or the least allowed if that
// would leave too little for another, unless only the usual one has room for the
// next Handshake packet too.
func (c *Conn) initialPacketSize(initial, handshake *sendItem, used int) int {
	limit := c.basePacketPayloadLimit()
	if c.budget.CanSend(used+limit+minimumQUICMTU) ||
		c.budget.CanSend(used+limit) && c.shareDatagram(initial, handshake, limit) && !c.shareDatagram(initial, handshake, minimumQUICMTU) {
		return limit
	}
	return minimumQUICMTU
}

// shareDatagram reports whether an Initial and a Handshake packet fit in one
// datagram of size.
func (c *Conn) shareDatagram(initial, handshake *sendItem, size int) bool {
	if initial == nil || handshake == nil {
		return false
	}
	room := size - c.handshakePacketSize(initialSpace, initial, minimumQUICMTU)
	return c.handshakePacketSize(handshakeSpace, handshake, room) <= room
}

// handshakeDataSendable reports whether queued handshake data can leave now,
// so an ACK owed in its space can go with it rather than by itself.
func (c *Conn) handshakeDataSendable(s *numberSpace, now time.Time) bool {
	size := c.initialPacketSize(nil, nil, 0)
	return ackBundleable(s, s.queue[0], s.queue[0].frame) && reclaimSent(s, false) &&
		c.congestion.CanSend(c.recovery.BytesInFlight, size, true, false) &&
		c.pacer.DelayFor(now, c.congestion, c.recovery.RTT.Smoothed, size) <= 0 && c.budget.CanSend(size)
}

// addHandshakeProbe gives a handshake PTO of space, whose first probe is
// queued, the second datagram RFC 9002 section 6.2.4 allows. It queues other
// handshake data not yet acknowledged, oldest first, as long as more of it then
// goes out, and repeats what goes out if that is one datagram: with a single
// datagram per PTO, a lossy link too often drops every try before the handshake
// times out. Both are exempt from congestion control, but not from the
// address's credit.
func (c *Conn) addHandshakeProbe(space int) error {
	c.handshakeProbes, c.probeOwed = 2, [2]bool{}
	c.probeOwed[space] = true
	// A server may be waiting for a Handshake packet to validate this address
	// (section 6.2.2.1), which an Initial doesn't do.
	if hs := &c.spaces[handshakeSpace]; !c.config.Server && space == initialSpace && c.writeKeys(handshakeSpace) != nil {
		if len(hs.queue) == 0 && hs.sent.len() == 0 {
			if err := c.enqueue(handshakeSpace, wire.PingFrame{}, 1); err != nil {
				return err
			}
		}
		c.probeOwed[handshakeSpace] = len(hs.queue) > 0
	}
	var queued [2][]*sendItem // by space
	for level := range queued {
		for _, item := range c.spaces[level].queue {
			if !item.acked {
				queued[level] = append(queued[level], item)
			}
		}
	}
	plan := c.planProbes(queued)
	for level := range queued {
		s := &c.spaces[level]
		if c.writeKeys(level) == nil {
			continue
		}
		outstanding := map[uint64]*sendItem{}
		for pn, item := range s.sent.items() {
			if _, ok := item.frame.(wire.CryptoFrame); ok && !item.acked && !item.queued {
				outstanding[pn] = item
			}
		}
		for _, pn := range slices.Sorted(maps.Keys(outstanding)) {
			item := outstanding[pn]
			if item.queued {
				continue // sent twice
			}
			with := queued
			with[level] = append(slices.Clip(with[level]), item)
			// A peer that lost an Initial can't read the rest, so one may take
			// the place of a Handshake packet. One left without credit is ready
			// for when there is some: its own PTO waits (armTimer).
			if next := c.planProbes(with); level == initialSpace && !c.budget.CanSend(plan.used+minimumQUICMTU) || next.sent[0]+next.sent[1] > plan.sent[0]+plan.sent[1] || next.sent[initialSpace] > plan.sent[initialSpace] {
				queued, plan = with, next
				item.queued = true
				s.appendQueue(item)
			}
		}
	}
	if plan.datagrams == 1 {
		// Repeat it ahead of anything that has to wait for credit.
		var twice [2][]*sendItem
		for level, items := range queued {
			n := plan.sent[level]
			twice[level] = slices.Concat(items[:n], items)
		}
		again := c.planProbes(twice)
		for level, n := range again.sent {
			// Several packets may carry one item, and an ACK for any of them
			// drops it from the queue.
			if n > plan.sent[level] {
				s := &c.spaces[level]
				s.queue = nil
				s.appendQueue(slices.Concat(queued[level][:n-plan.sent[level]], queued[level])...)
			}
		}
	}
	return nil
}

// probePlan is what a handshake PTO sends: its datagrams, the packets of each
// space in them, and the credit they use.
type probePlan struct {
	datagrams int
	sent      [2]int
	used      int
}

// planProbes is what the PTO's two datagrams would carry of the items queued in
// the Initial and Handshake spaces, given the address's credit.
func (c *Conn) planProbes(queued [2][]*sendItem) (p probePlan) {
	// Sending changes what is owed, so work on that and put it back. A Handshake
	// packet's ACK gives way if it doesn't fit, so only an Initial's matters.
	owed, initial := c.probeOwed, &c.spaces[initialSpace]
	pending, eliciting := initial.ackPending, initial.unackedEliciting
	defer func() {
		c.probeOwed, initial.ackPending, initial.unackedEliciting = owed, pending, eliciting
	}()
	for ; p.datagrams < 2; p.datagrams++ {
		next := [2]*sendItem{}
		for space, items := range queued {
			if len(items) > 0 {
				next[space] = items[0]
			}
		}
		order, together := c.probeOrder(next[initialSpace], next[handshakeSpace], p.used)
		sent := false
		for _, space := range order {
			if next[space] == nil || p.datagrams == 1 && c.probeOwed[handshakeSpace-space] && !together {
				continue // nothing to send, or not as the last probe
			}
			size := c.initialPacketSize(next[initialSpace], next[handshakeSpace], p.used)
			if space == handshakeSpace {
				size = c.handshakePacketSize(space, next[space], c.creditRoom(p.used))
			}
			if !c.budget.CanSend(p.used + size) {
				continue
			}
			p.used += size
			for level := range queued {
				if level != space && !together {
					continue
				}
				if level == initialSpace && c.handshakePacketSize(level, next[level], minimumQUICMTU) > c.handshakePacketSize(level, next[level], 0) {
					initial.ackPending, initial.unackedEliciting = false, 0 // it takes the ACK along
				}
				queued[level] = queued[level][1:]
				c.probeOwed[level] = false
				p.sent[level]++
				if level == handshakeSpace && !c.config.Server {
					queued[initialSpace] = nil // a Handshake packet ends a client's Initials
				}
			}
			sent = true
			break
		}
		if !sent {
			break
		}
	}
	return p
}

// probeOrder is the order in which the next Initial and Handshake packets get to
// lead a datagram, after used bytes of credit, and whether they share it.
// Initials go first, unless one could take the credit that a Handshake packet is
// owed.
func (c *Conn) probeOrder(initial, handshake *sendItem, used int) (order [2]int, together bool) {
	order = [2]int{initialSpace, handshakeSpace}
	if initial == nil || handshake == nil {
		return order, false
	}
	size := c.initialPacketSize(initial, handshake, used)
	if c.budget.CanSend(used+size) && c.shareDatagram(initial, handshake, size) {
		return order, true
	}
	if c.probeOwed[handshakeSpace] && !c.budget.CanSend(used+size+c.handshakePacketSize(handshakeSpace, handshake, c.creditRoom(used+size))) {
		order = [2]int{handshakeSpace, initialSpace}
	}
	return order, false
}

// nextHandshakeItem is the next item space would send, nil if none. An Initial
// ACK owed counts, as its packet takes a whole datagram too.
func (c *Conn) nextHandshakeItem(space int) *sendItem {
	if item := c.queuedHandshakeItem(space); item != nil {
		return item
	}
	if space == initialSpace && c.spaces[space].ackPending && c.writeKeys(space) != nil {
		return &sendItem{frame: wire.PingFrame{}}
	}
	return nil
}

// queuedHandshakeItem is the next item queued in space, nil if none.
func (c *Conn) queuedHandshakeItem(space int) *sendItem {
	if c.writeKeys(space) != nil {
		for _, item := range c.spaces[space].queue {
			if !item.acked {
				return item
			}
		}
	}
	return nil
}

// creditRoom is how large a handshake packet the address's credit allows once
// used bytes of it are spent.
func (c *Conn) creditRoom(used int) int {
	if c.budget.CanSend(used + minimumQUICMTU) {
		return minimumQUICMTU
	}
	return max(int(c.budget.credit)-used, 0)
}

// followerRoom is how much of room a 1-RTT packet may use behind a Handshake
// one, leaving credit for the next if there is enough. An Initial needs no such
// care: a Handshake packet goes first only if both can't be sent (probeOrder).
func (c *Conn) followerRoom(room int) int {
	item := c.queuedHandshakeItem(handshakeSpace)
	if item == nil {
		return room
	}
	if size := c.handshakePacketSize(handshakeSpace, item, 0); c.budget.CanSend(size) && !c.budget.CanSend(size+room) {
		return int(c.budget.credit) - size
	}
	return room
}

// handshakePacketSize is the size of a packet carrying item before padding, with
// the ACK its space owes if that fits in room, as bundleACK decides.
func (c *Conn) handshakePacketSize(space int, item *sendItem, room int) int {
	s := &c.spaces[space]
	size := func(payload []byte, err error) int {
		if err != nil {
			return minimumQUICMTU
		}
		header, err := c.makeHeader(space, s.nextPN, len(payload)+16)
		if err != nil {
			return minimumQUICMTU
		}
		return len(header) + len(payload) + 16
	}
	if ackBundleable(s, item, item.frame) {
		if ack, err := s.received.ackView(time.Time{}, 0); err == nil {
			ack.Delay = 0
			payload, err := ack.Append(nil)
			if err == nil {
				payload, err = item.frame.Append(payload)
			}
			if n := size(payload, err); n <= room {
				return n
			}
		}
	}
	return size(item.frame.Append(nil))
}
