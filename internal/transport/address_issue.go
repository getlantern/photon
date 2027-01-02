package transport

import (
	"errors"
	"net/netip"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// IssueAddressToken queues one fresh NEW_TOKEN for a client whose address is
// validated (addressTokenReady). The endpoint must supply that address. A fresh
// call creates a distinct token; recovery retains and retransmits the original
// frame bytes.
// This is not an application authentication or early-data acceptance decision.
func (c *Conn) IssueAddressToken(address netip.AddrPort, now time.Time) error {
	if err := c.check(); err != nil {
		return err
	}
	if !c.config.Server {
		return errors.New("quic: only servers issue address tokens")
	}
	if !c.addressTokenReady() {
		return ErrHandshakeUnconfirmed
	}
	if c.config.AddressTokens == nil {
		return errors.New("quic: address token issuance disabled")
	}
	issue := c.config.AddressTokens.Issue
	if c.carefulResume.enabled {
		id := c.carefulResume.id
		issue = func(address netip.AddrPort, version wire.Version, now time.Time) ([]byte, error) {
			return c.config.AddressTokens.IssueResume(address, version, now, id)
		}
	}
	opaque, err := issue(address, c.config.Version, now)
	if err != nil {
		return err
	}
	size := len(opaque) + 16
	// Optional token issuance must not close a connection whose send queue is full.
	if size > c.availableSendBytes() {
		return ErrSendBuffer
	}
	if err := c.enqueue(applicationSpace, wire.NewTokenFrame{Token: opaque}, size); err != nil {
		return err
	}
	c.sendHandshakeFollowUpsFirst()
	return nil
}

// addressTokenReady reports whether the client has shown that it receives at
// its address: by a Handshake packet, or by the Retry or address token it came
// with. With a token, its next one can leave in the server's first flight. A client
// whose whole exchange takes one round trip, with 0-RTT, is gone before the
// handshake completes at the server, and would have no token for next time.
func (c *Conn) addressTokenReady() bool {
	return c.confirmed || c.budget.Validated() && c.writeKeys(applicationSpace) != nil
}

// sendHandshakeFollowUpsFirst moves what a server queues as its handshake
// completes (HANDSHAKE_DONE, the address token, connection IDs and session
// tickets) ahead of everything else in the queue but the path validation frames at
// its head, which stay there (queuedPathResponse). Response data is often queued
// by then, more than the window holds: after 0-RTT, or written before the
// client's Finished. Behind it, they reached the client with the last of the
// response, and one that closed on reading that lost its token. Its next
// connection then had its first flight held to the anti-amplification limit,
// a round trip more.
func (c *Conn) sendHandshakeFollowUpsFirst() {
	s := &c.spaces[applicationSpace]
	if c.multipath != nil && c.confirmed {
		// The path enqueue picks for control frames, not always path 0: a
		// token that waited for queue space may find that one silent.
		id, ok := c.survivingPath(^uint64(0))
		if !ok {
			return
		}
		s = c.multipath.path(id).application.space
	}
	followUp := func(item *sendItem) bool {
		switch item.frame.(type) {
		case wire.HandshakeDoneFrame, wire.NewTokenFrame, wire.NewConnectionIDFrame, wire.CryptoFrame:
			return true
		}
		return false
	}
	ahead := 0
	for ahead < len(s.queue) {
		_, response := s.queue[ahead].frame.(wire.PathResponseFrame)
		_, challenge := s.queue[ahead].frame.(wire.PathChallengeFrame)
		if !response && !challenge && !s.queue[ahead].acked {
			break
		}
		ahead++
	}
	for i := ahead; i < len(s.queue); i++ {
		item := s.queue[i]
		if !followUp(item) {
			continue
		}
		if i != ahead {
			copy(s.queue[ahead+1:i+1], s.queue[ahead:i])
			s.queue[ahead] = item
			s.uniformTail = nil // reordered: choose afresh (prioritizeStreams)
		}
		ahead++
	}
}
