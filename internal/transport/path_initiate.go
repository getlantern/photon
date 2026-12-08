package transport

import (
	"errors"
	"net/netip"

	"github.com/getlantern/photon/internal/wire"
)

var errPathInitiation = errors.New("quic: path cannot be initiated")

// initiateMultipathPath starts validation on an unused, CID-prepared path ID.
// Only a client can initiate. A successfully queued attempt consumes the ID
// even if validation subsequently fails; abandonment leaves its tombstone.
// Failure before queuing any probe leaves the ID available for another attempt.
func (c *Conn) initiateMultipathPath(id uint64, local, remote netip.AddrPort) error {
	if err := c.check(); err != nil {
		return err
	}
	if c.multipath == nil || !c.confirmed {
		return ErrHandshakeUnconfirmed
	}
	p := c.multipath
	if c.config.Server || id <= p.highestInitiated || id > p.localMax || id > p.peerMax || p.abandonment(id) != nil {
		return errPathInitiation
	}
	tuple, err := canonicalPathTuple(local, remote)
	if err != nil {
		return err
	}
	// A socket cannot reach the other family; the resulting write error would
	// remove the whole connection rather than fail only this request.
	if tuple.local.Addr().Is4() != tuple.remote.Addr().Is4() {
		return errPathBinding
	}
	// RFC 10069 section 2.2 retains the handshake-address
	// restriction. Other server addresses may still be used for new paths.
	if c.peerParams.DisableActiveMigration && (!c.handshakeRemote.IsValid() || tuple.remote == c.handshakeRemote) {
		return errPathInitiation
	}
	state := p.path(id)
	if state == nil || state.application != nil || len(state.peer.active[state.peer.current].cid) == 0 {
		return errPathInitiation
	}
	advertised := false
	for seq := range state.local.active {
		if state.local.sent[seq] {
			advertised = true
			break
		}
	}
	if !advertised {
		return errPathInitiation
	}
	app := newPathApplication(c.multipath.congestionControl)
	app.network = &tuple
	// Client transmissions are exempt from the server's amplification limit.
	// This is independent of the PATH_CHALLENGE reachability/MTU validation.
	app.budget.Validate()
	state.application = app
	if err := c.validateMultipathPath(id); err != nil {
		state.application = nil
		return err
	}
	p.highestInitiated = id
	c.publishPathAddress(id, tuple)
	c.abandonSkippedPaths()
	return nil
}

// abandonSkippedPaths abandons the unused IDs an initiation jumped over: they
// can never be initiated, and each would otherwise hold one of the capacity
// IDs the peer and we keep open (path_limits.go) for the connection's life.
// RFC 10069 §3.4 allows abandoning an unused path to remove such a hole. An
// abandonment that can't be queued yet is retried from refreshPathLimits, on
// the next ACK or multipath timer: skippedThrough only passes IDs that are
// handled.
func (c *Conn) abandonSkippedPaths() {
	p := c.multipath
	for id := max(p.skippedThrough+1, 1); id < p.highestInitiated; id++ {
		state := p.path(id)
		if p.abandonment(id) == nil && (state == nil || state.application == nil) {
			// NO_ERROR (0): the path is closed for no fault.
			if err := c.queuePathControl(p.highestInitiated, wire.PathAbandonFrame{PathID: id}); err != nil {
				p.limitsDeferred = true
				return
			}
			if _, err := p.beginAbandon(id); err != nil {
				return
			}
		}
		p.skippedThrough = id
	}
}
