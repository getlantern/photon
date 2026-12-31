package transport

import (
	"context"
	"errors"
	"net/netip"
	"time"
)

// SupportsMultipath reports confirmed mutual negotiation. Owner goroutine only.
func (c *Conn) SupportsMultipath() bool { return c.confirmed && c.multipathNegotiated() }

// blockedWait keeps a wait going when its BLOCKED frame could not be queued
// for want of room or a path: the frame is advisory, and the next check
// tries again.
func blockedWait(err error) error {
	if errors.Is(err, ErrSendBuffer) || errors.Is(err, errNoPathForControl) {
		return nil
	}
	return err
}

// OpenPath owns a new socket and returns only after its path is validated.
// The caller supplies an unused ID and concrete local/remote addresses.
func (s *UDPServer) OpenPath(ctx context.Context, c *Conn, id uint64, local, remote netip.AddrPort) (netip.AddrPort, error) {
	if !local.IsValid() || local.Addr().IsUnspecified() || local.Addr().IsMulticast() {
		return netip.AddrPort{}, errPathBinding
	}
	tuple, err := canonicalPathTuple(netip.AddrPortFrom(local.Addr(), 1), remote)
	if err != nil {
		return netip.AddrPort{}, err
	}
	if tuple.local.Addr().Is4() != tuple.remote.Addr().Is4() {
		return netip.AddrPort{}, errPathBinding
	}
	if err := s.waitConfirmed(ctx, c); err != nil {
		return netip.AddrPort{}, err
	}
	err = s.Wait(ctx, func(e *ServerEndpoint) (bool, error) {
		if _, ok := e.router.entries[c]; !ok || e.networks[c] == nil {
			return true, errConnectionOwner
		}
		if err := c.check(); err != nil {
			return true, err
		}
		if err := e.networks[c].activate(time.Now()); err != nil {
			return true, err
		}
		p := c.multipath
		if p == nil || c.config.Server || p.baseOnly || id <= p.highestInitiated || id > maxAbandonedPaths-1 || p.abandonment(id) != nil {
			return true, errPathInitiation
		}
		// Above a maximum, wait for it to rise as abandoned paths are
		// released (path_limits.go), telling the peer when its own is the
		// limit. Missing peer CIDs wait the same way.
		if id > p.peerMax {
			return false, blockedWait(c.queuePathsBlocked())
		}
		if id > p.localMax {
			return false, nil
		}
		state := p.path(id)
		if state != nil && state.application != nil {
			return true, errPathInitiation
		}
		if state == nil || len(state.peer.active[state.peer.current].cid) == 0 {
			return false, blockedWait(c.queuePathCIDsBlocked(id))
		}
		for seq := range state.local.active {
			if state.local.sent[seq] {
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		return netip.AddrPort{}, err
	}
	socket, address, err := s.openSocket(ctx, local, openedSocket{conn: c, path: id, pending: true})
	if err != nil {
		return netip.AddrPort{}, err
	}
	success := false
	defer func() {
		if !success {
			if s.Do(context.Background(), func(e *ServerEndpoint) error { return s.openingFailed(e, c, id, address) }) != nil {
				socket.Close()
			}
		}
	}()
	if err = s.initiatePath(ctx, c, id, address, remote); err != nil {
		return netip.AddrPort{}, err
	}
	err = s.Wait(ctx, func(e *ServerEndpoint) (bool, error) {
		if _, ok := e.router.entries[c]; !ok {
			return true, errConnectionOwner
		}
		if err := c.check(); err != nil {
			return true, err
		}
		p := c.multipath
		if p == nil || p.abandonment(id) != nil {
			return true, errors.New("quic: path abandoned during validation")
		}
		state := p.path(id)
		if state == nil || state.application == nil {
			return true, errPathInitiation
		}
		if state.application.validation.state != PathValidated {
			return false, nil
		}
		if by, ok := s.opened[address]; ok {
			by.pending = false
			s.opened[address] = by
		}
		return true, nil
	})
	if err != nil {
		return netip.AddrPort{}, err
	}
	success = true
	return address, nil
}

// ClosePathSocket retires a socket allocated by OpenPath.
func (s *UDPServer) ClosePathSocket(ctx context.Context, address netip.AddrPort) error {
	return s.removeSocket(ctx, address)
}
