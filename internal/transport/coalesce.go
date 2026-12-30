package transport

import (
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
	s.queue = append(pieces, s.queue[1:]...)
	return nil
}

// probing reports whether space's next ack-eliciting packet is a PTO probe,
// which congestion control and pacing must not hold back.
func (c *Conn) probing(space int) bool {
	if space == applicationSpace {
		return c.probeAllowance
	}
	if space == initialSpace && c.handshakeOwed {
		return c.handshakeProbes > 1 // the last is for the Handshake packet
	}
	return c.handshakeProbes > 0
}

// initialPacketSize is the size to pad an Initial's datagram to: the usual one,
// or the least allowed if the address has credit only for that.
func (c *Conn) initialPacketSize() int {
	if limit := c.basePacketPayloadLimit(); c.budget.CanSend(limit) {
		return limit
	}
	return minimumQUICMTU
}

// handshakeDataSendable reports whether queued handshake data can leave now,
// so an ACK owed in its space can go with it rather than by itself.
func (c *Conn) handshakeDataSendable(s *numberSpace, now time.Time) bool {
	size := c.initialPacketSize()
	return ackBundleable(s, s.queue[0], s.queue[0].frame) && reclaimSent(s, false) &&
		c.congestion.CanSend(c.recovery.BytesInFlight, size, true, false) &&
		c.pacer.DelayFor(now, c.congestion, c.recovery.RTT.Smoothed, size) <= 0 && c.budget.CanSend(size)
}

// addHandshakeProbe gives a handshake PTO of space, whose first probe is
// queued, the second datagram RFC 9002 section 6.2.4 allows. It queues other
// handshake data not yet acknowledged, oldest first, and all of it again if one
// datagram holds it: with a single datagram per PTO, a lossy link too often
// drops every try before the handshake times out. Both are exempt from
// congestion control, but not from the address's credit.
func (c *Conn) addHandshakeProbe(space int) error {
	c.handshakeProbes, c.handshakeOwed = 2, space == handshakeSpace
	// A server may be waiting for a Handshake packet to validate this address
	// (section 6.2.2.1), which an Initial doesn't do.
	if hs := &c.spaces[handshakeSpace]; !c.config.Server && space == initialSpace && c.writeKeys(handshakeSpace) != nil {
		if len(hs.queue) == 0 && hs.sent.len() == 0 {
			if err := c.enqueue(handshakeSpace, wire.PingFrame{}, 1); err != nil {
				return err
			}
		}
		c.handshakeOwed = len(hs.queue) > 0
	}
	var queued [2][]*sendItem // by space
	for level := range queued {
		for _, item := range c.spaces[level].queue {
			if !item.acked {
				queued[level] = append(queued[level], item)
			}
		}
	}
	for level := range queued {
		s := &c.spaces[level]
		most := 2
		if level < space && !c.budget.CanSend(2*c.basePacketPayloadLimit()) {
			// An Initial that doesn't fit beside the probe couldn't be sent, and
			// would take the place of a Handshake packet that could.
			most = 1
		}
		for c.writeKeys(level) != nil {
			var oldest *sendItem
			first := ^uint64(0)
			for pn, item := range s.sent.all() {
				if _, ok := item.frame.(wire.CryptoFrame); ok && !item.acked && !item.queued && pn < first {
					oldest, first = item, pn
				}
			}
			if oldest == nil {
				break
			}
			with := queued
			with[level] = append(with[level], oldest)
			if c.handshakeDatagrams(with) > most {
				break
			}
			queued = with
			oldest.queued = true
			s.appendQueue(oldest)
		}
	}
	if c.handshakeDatagrams(queued) == 1 {
		for level, items := range queued {
			// Several packets may carry one item, and an ACK for any of them
			// drops it from the queue.
			c.spaces[level].appendQueue(items...)
		}
	}
	return nil
}

// handshakeDatagrams is how many datagrams the queued items of the Initial and
// Handshake spaces take, each holding at most one packet of a space. A client's
// first Handshake packet is the end of its Initials.
func (c *Conn) handshakeDatagrams(queued [2][]*sendItem) (n int) {
	initials, handshakes := queued[initialSpace], queued[handshakeSpace]
	for ; len(initials)+len(handshakes) > 0; n++ {
		if len(initials) == 0 {
			handshakes = handshakes[1:]
			continue
		}
		room := c.initialPacketSize() - c.handshakePacketSize(initialSpace, initials[0])
		initials = initials[1:]
		if len(handshakes) > 0 && c.handshakePacketSize(handshakeSpace, handshakes[0]) <= room {
			handshakes = handshakes[1:]
			if !c.config.Server {
				initials = nil
			}
		}
	}
	return n
}

// handshakePacketsFit reports whether the next Initial and Handshake packets
// share a datagram.
func (c *Conn) handshakePacketsFit() bool {
	size := 0
	for space := range handshakeSpace + 1 {
		next := &sendItem{frame: wire.PingFrame{}} // or an ACK alone
		for _, item := range c.spaces[space].queue {
			if !item.acked {
				next = item
				break
			}
		}
		size += c.handshakePacketSize(space, next)
	}
	return size <= c.initialPacketSize()
}

// handshakePacketSize is the size of a packet carrying item before padding, with
// the ACK its space owes if bundleACK would add it.
func (c *Conn) handshakePacketSize(space int, item *sendItem) int {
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
			if n := size(payload, err); n <= minimumQUICMTU {
				return n
			}
		}
	}
	return size(item.frame.Append(nil))
}
