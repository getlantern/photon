package transport

import (
	"crypto/sha256"
	"sync"
	"time"
)

// shardResetIndex is a listener's record of which shards hold which stateless
// reset tokens (docs/SHARDING.md, phase 3b). A peer's stateless reset carries
// a random destination ID, so it hashes to an arbitrary shard; that shard asks
// here which shard holds the token and hands the datagram over. Keys come from
// the shards' resetTokenIndex MACs, which share one key, never raw tokens.
// Each shard updates it only when its connections' tokens change, while every
// unauthenticated short-header datagram reads it, so reads share the lock. It
// is safe for concurrent use.
type shardResetIndex struct {
	mu     sync.RWMutex
	owners map[[sha256.Size]byte]map[int]int // key, then shard, to holders
}

func newShardResetIndex() *shardResetIndex {
	return &shardResetIndex{owners: make(map[[sha256.Size]byte]map[int]int)}
}

func (x *shardResetIndex) add(key [sha256.Size]byte, shard int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.owners[key] == nil {
		x.owners[key] = make(map[int]int)
	}
	x.owners[key][shard]++
}

func (x *shardResetIndex) remove(key [sha256.Size]byte, shard int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	holders := x.owners[key]
	if holders[shard] <= 1 {
		delete(holders, shard)
	} else {
		holders[shard]--
	}
	if len(holders) == 0 {
		delete(x.owners, key)
	}
}

// other returns the one shard other than self holding key, and whether self
// holds it too. It reports false when no other shard does, and when several
// do: like an ambiguous match within one owner, an ambiguous token chooses no
// connection.
func (x *shardResetIndex) other(key [sha256.Size]byte, self int) (shard int, ok, selfHolds bool) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	for holder := range x.owners[key] {
		if holder == self {
			selfHolds = true
			continue
		}
		if ok {
			return 0, false, selfHolds
		}
		shard, ok = holder, true
	}
	return shard, ok, selfHolds
}

// heldByOthers reports whether any shard other than self holds key.
func (x *shardResetIndex) heldByOthers(key [sha256.Size]byte, self int) bool {
	x.mu.RLock()
	defer x.mu.RUnlock()
	for holder := range x.owners[key] {
		if holder != self {
			return true
		}
	}
	return false
}

// shardResetQueue bounds reset handoffs waiting for a shard. A full queue drops
// the handoff, which costs the connection a timeout instead of a prompt reset,
// rather than letting one shard block another.
const shardResetQueue = 64

// handOffShardReset offers a datagram this shard could not authenticate, nor
// match to a reset token of its own, to the one other shard holding its
// trailing token. It reports whether it took the datagram's buffer.
func (s *UDPServer) handOffShardReset(p receivedUDP) bool {
	index := s.endpoint.router.resetIndex
	if s.shards == nil || index == nil || index.shared == nil || len(p.data) < 21 || p.data[0]&0x80 != 0 {
		return false
	}
	shard, ok, selfHolds := index.shared.other(index.key(p.data[len(p.data)-16:]), s.shardIndex)
	if !ok {
		return false
	}
	// Several eligible connections here made the token ambiguous, which one
	// owner would treat as matching none; another shard must not settle it.
	if selfHolds {
		if _, ambiguous := s.endpoint.localResetMatch(p.data, p.local, p.peer, time.Now(), nil); ambiguous {
			return false
		}
	}
	target := s.shards.servers[shard]
	select {
	case target.resetHandoffs <- p:
		return true
	default:
		return false
	}
}

// handleShardReset checks a datagram another shard handed over for a reset
// token of this shard's connections, and nothing else: it is never routed by
// its ID, admitted or answered, so a handoff cannot loop or create state. It
// returns the connection the reset ended, if any.
func (s *UDPServer) handleShardReset(p receivedUDP) *Conn {
	defer releaseReadBuffer(p.buffer)
	if s.endpoint.closed {
		return nil
	}
	// The match re-checks the peer's address and the token in constant time;
	// the receive error reports the reset to the connection and needs no
	// handling here.
	c, _ := s.endpoint.receiveResetFallback(p.data, p.local, p.peer, time.Now(), p.marking, nil)
	return c
}
