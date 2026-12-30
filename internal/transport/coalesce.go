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
// 16-byte tag, 11 of CRYPTO type, offset and length, and 22 for an ACK.
const cryptoOverhead = 55 + 16 + 11 + 22

// minimumCryptoChunk bounds how small a long token makes the pieces.
const minimumCryptoChunk = 256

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

// cryptoChunk is how much handshake data one packet of space carries.
func (c *Conn) cryptoChunk(space int) int {
	size := minimumQUICMTU - cryptoOverhead
	if space == initialSpace {
		size -= len(c.retryToken)
	}
	return max(size, minimumCryptoChunk)
}

// handshakeDataSendable reports whether queued handshake data can leave now,
// so an ACK owed in its space can go with it rather than by itself.
func (c *Conn) handshakeDataSendable(s *numberSpace, now time.Time) bool {
	size := c.basePacketPayloadLimit()
	return ackBundleable(s, s.queue[0], s.queue[0].frame) && reclaimSent(s, false) &&
		c.congestion.CanSend(c.recovery.BytesInFlight, size, true, false) &&
		c.pacer.DelayFor(now, c.congestion, c.recovery.RTT.Smoothed, size) <= 0 && c.budget.CanSend(size)
}

// addHandshakeProbe gives a handshake PTO, whose first probe is queued, the
// second datagram RFC 9002 section 6.2.4 allows. It queues other handshake
// data not yet acknowledged, oldest first, and all of it again if one datagram
// holds it: with a single datagram per PTO, a lossy link too often drops every
// try before the handshake times out. All but the first packet are sent under
// the usual congestion limits.
func (c *Conn) addHandshakeProbe() {
	var queued [2][]*sendItem // by space
	for space := initialSpace; space <= handshakeSpace; space++ {
		for _, item := range c.spaces[space].queue {
			if !item.acked {
				queued[space] = append(queued[space], item)
			}
		}
	}
	for space := initialSpace; space <= handshakeSpace; space++ {
		s := &c.spaces[space]
		for c.writeKeys(space) != nil {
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
			with[space] = append(with[space], oldest)
			if c.handshakeDatagrams(with) > 2 {
				break
			}
			queued = with
			oldest.queued = true
			s.appendQueue(oldest)
		}
	}
	if c.handshakeDatagrams(queued) != 1 {
		return
	}
	for space, items := range queued {
		// Several packets may carry one item, and an ACK for any of them drops
		// it from the queue.
		c.spaces[space].appendQueue(items...)
	}
}

// handshakeDatagrams is how many datagrams the queued items of the Initial and
// Handshake spaces take, at most: each holds one packet of a space, and the
// Initial's token takes room from what follows it.
func (c *Conn) handshakeDatagrams(queued [2][]*sendItem) (n int) {
	initials, handshakes := queued[initialSpace], queued[handshakeSpace]
	for ; len(initials)+len(handshakes) > 0; n++ {
		room := c.basePacketPayloadLimit()
		if len(initials) > 0 {
			room -= initials[0].bytes + cryptoOverhead + len(c.retryToken)
			initials = initials[1:]
		} else {
			handshakes = handshakes[1:]
			continue
		}
		if len(handshakes) > 0 && handshakes[0].bytes+cryptoOverhead <= room {
			handshakes = handshakes[1:]
		}
	}
	return n
}
