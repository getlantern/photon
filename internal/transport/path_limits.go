package transport

import (
	"errors"

	"github.com/getlantern/photon/internal/wire"
)

// RFC 10069 §4.6 lets an endpoint raise its maximum path ID with MAX_PATH_ID.
// Photon keeps the IDs it has opened to the peer at the path capacity: every
// abandoned ID whose state is gone, whether collected after both PATH_ABANDONs
// or abandoned before it held any, releases one, and the maximum rises by the
// number released. A connection can then open up to 4,095 path IDs over its
// life, never more than capacity at once. The maximum stops below
// maxAbandonedPaths, so the peer can never make stop run out of tombstones,
// and where the lifetime CID budget can no longer give a new ID its CIDs
// (cidBudgetMaximum).

// localMaximumTarget returns the maximum path ID that keeps capacity IDs open.
func (p *pathCIDs) localMaximumTarget() uint64 {
	if p.limitStale {
		var released uint64
		for id := range p.abandoned {
			if p.paths[id] == nil {
				released++
			}
		}
		p.released, p.limitStale = released, false
	}
	return min(uint64(p.capacity-1)+p.released, maxAbandonedPaths-1, 1<<32-1)
}

// cidBudgetMaximum is the highest maximum path ID the connection's lifetime
// CID budget (local_ids.go) can still give CIDs: one issue target for each
// ID not yet advertised. Raising past it would let the peer wait on a path
// we can't give CIDs to.
func (p *pathCIDs) cidBudgetMaximum() uint64 {
	perPath := issueTarget(p.peerLimit)
	paths := uint64(max(p.localTemplate.remainingLifetime(), 0)) / perPath
	pending := p.localMax - min(p.advertisedThrough, p.localMax)
	if paths <= pending {
		return p.localMax
	}
	return p.localMax + paths - pending
}

// refreshPathLimits raises the local maximum path ID when abandoned paths have
// been released, telling the peer with MAX_PATH_ID, then issues CIDs for every
// path ID both maxima now allow. A full send buffer leaves the rest for the
// next call, which an ACK makes as soon as it frees room (limitsDeferred),
// so the retry doesn't wait on a timer an idle connection may never arm.
// Nothing is raised that the peer was not told.
func (c *Conn) refreshPathLimits() error {
	p := c.multipath
	if p == nil || p.baseOnly {
		return nil
	}
	p.limitsDeferred = false
	c.abandonSkippedPaths()
	if target := min(p.localMaximumTarget(), p.cidBudgetMaximum()); target > p.localMax {
		err := c.queuePathControl(0, wire.MaxPathIDFrame{Maximum: target})
		switch {
		case err == nil:
			p.localMax = target
		case errors.Is(err, ErrSendBuffer) || errors.Is(err, errNoPathForControl):
			p.limitsDeferred = true
		default:
			return err
		}
	}
	return c.advertiseNewPaths()
}

// advertiseNewPaths issues CIDs, under the EnableMultipath policy, for each
// path ID up to both maxima that has none yet, so the peer can open it.
func (c *Conn) advertiseNewPaths() error {
	p := c.multipath
	if !c.config.EnableMultipath || p == nil || p.baseOnly {
		return nil
	}
	for id := p.advertisedThrough + 1; id <= min(p.localMax, p.peerMax); id++ {
		if p.abandonment(id) == nil {
			if p.path(id) == nil && len(p.paths) >= p.capacity {
				return nil
			}
			if err := c.advertisePathCIDs(id); err != nil {
				if errors.Is(err, ErrSendBuffer) || errors.Is(err, errNoPathForControl) {
					p.limitsDeferred = true
					return nil
				}
				return err
			}
			// The lifetime CID budget ran out: the path got none, so it
			// stays unadvertised rather than leave the peer waiting.
			if s := p.path(id); s == nil || len(s.local.active) == 0 {
				return nil
			}
		}
		p.advertisedThrough = id
	}
	return nil
}

// queuePathsBlocked tells the peer, once per maximum, that its limit stopped
// a path from opening (RFC 10069 §4.7).
func (c *Conn) queuePathsBlocked() error {
	p := c.multipath
	if p.pathsBlockedSent && p.pathsBlockedAt == p.peerMax {
		return nil
	}
	if err := c.queuePathControl(0, wire.PathsBlockedFrame{Maximum: p.peerMax}); err != nil {
		return err
	}
	p.pathsBlockedAt, p.pathsBlockedSent = p.peerMax, true
	return nil
}

// queuePathCIDsBlocked tells the peer, once per path and sequence, that a
// path is waiting for its CIDs (RFC 10069 §4.8). Recording each path apart
// keeps concurrent waits from re-sending each other's frames on every wake.
func (c *Conn) queuePathCIDsBlocked(id uint64) error {
	p := c.multipath
	var next uint64
	if s := p.path(id); s != nil {
		for seq := range s.peer.active {
			next = max(next, seq+1)
		}
		next = max(next, s.peer.retireBefore)
	}
	if sent, ok := p.cidsBlocked[id]; ok && sent == next {
		return nil
	}
	if err := c.queuePathControl(0, wire.PathCIDsBlockedFrame{PathID: id, NextSequence: next}); err != nil {
		return err
	}
	if p.cidsBlocked == nil {
		p.cidsBlocked = make(map[uint64]uint64)
	}
	for waiting := range p.cidsBlocked {
		if waiting <= p.highestInitiated || p.abandonment(waiting) != nil {
			delete(p.cidsBlocked, waiting)
		}
	}
	p.cidsBlocked[id] = next
	return nil
}
