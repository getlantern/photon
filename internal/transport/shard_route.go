package transport

import (
	"errors"
	"hash/maphash"
	"runtime"
)

// Sharded owners (docs/SHARDING.md) spread one listener socket's connections
// across several run loops. Every datagram routes by one rule, the keyed hash
// of its destination connection ID modulo the shard count. There is no
// telling client-chosen IDs from server-issued ones, because none is needed: a
// client's first DCID hashes to the shard that admits the connection, and
// every ID the server issues is drawn until it hashes back to that shard. No
// bits are reserved, so issued IDs stay fully random at any length.

// maxShards bounds the default shard count, and maxRequestedShards an
// explicit one (ID generation costs about one draw per shard).
const maxShards, maxRequestedShards = 16, 256

// errShardDraws reports a generator whose IDs didn't reach the wanted shard
// within the draw bound, such as one returning too few distinct IDs. The
// caller falls back to a shared ID registry or one shard.
var errShardDraws = errors.New("quic: connection ID generator did not reach the shard")

// minShardedCIDLength is the shortest connection ID that can be sharded.
// Zero-length IDs can't be routed by ID at all: connections are told apart by
// peer tuple, inside one owner. One-byte IDs have only 256 values, so under a
// fixed seed some shard may hash from none of them and could never issue an
// ID. Two bytes give at least 256 values per shard even at maxRequestedShards.
const minShardedCIDLength = 2

// shardCount is the number of shards for a listener: requested if positive
// (capped at maxRequestedShards), otherwise GOMAXPROCS capped at maxShards,
// and one for connection IDs shorter than minShardedCIDLength.
func shardCount(requested, cidLength int) int {
	if cidLength < minShardedCIDLength {
		return 1
	}
	if requested > 0 {
		return min(requested, maxRequestedShards)
	}
	return max(1, min(runtime.GOMAXPROCS(0), maxShards))
}

// shardRouter maps destination connection IDs to shards. The seed is per
// listener and random, so a client can't choose IDs that pile its
// connections onto one shard. It is immutable and safe for concurrent use.
type shardRouter struct {
	n         int
	cidLength int // short-header destination ID length
	seed      maphash.Seed
}

func newShardRouter(n, cidLength int) shardRouter {
	if cidLength < minShardedCIDLength {
		n = 1 // see shardCount
	}
	return shardRouter{n: max(n, 1), cidLength: cidLength, seed: maphash.MakeSeed()}
}

// shardOf is the shard that owns a connection ID.
func (r shardRouter) shardOf(cid []byte) int {
	if r.n == 1 {
		return 0
	}
	return int(maphash.Bytes(r.seed, cid) % uint64(r.n))
}

// route reads a datagram's destination connection ID and returns its shard.
// ok is false for a datagram too short to hold its header's ID, which the
// caller treats as it does today (a dropped or unknown datagram). A long
// header carries the ID's length, read under RFC 8999's version-independent
// layout, so IDs up to 255 bytes from other versions route too: such a
// datagram reaches a shard, which answers it with Version Negotiation as
// today. A short header's ID has the listener's fixed length.
func (r shardRouter) route(datagram []byte) (shard int, ok bool) {
	if len(datagram) == 0 {
		return 0, false
	}
	var cid []byte
	if datagram[0]&0x80 != 0 {
		// Long header: first byte, 4-byte version, DCID length, DCID.
		if len(datagram) < 6 {
			return 0, false
		}
		n := int(datagram[5])
		if len(datagram) < 6+n {
			return 0, false
		}
		cid = datagram[6 : 6+n]
	} else {
		if len(datagram) < 1+r.cidLength {
			return 0, false
		}
		cid = datagram[1 : 1+r.cidLength]
	}
	return r.shardOf(cid), true
}

// shardDrawBound is how many IDs generateShardCID draws per shard before
// giving up. With IDs of at least minShardedCIDLength bytes from a uniform
// generator, each shard hashes from about 1/n of the ID space, so drawing
// within 64n fails except with probability about (1-1/n)^(64n) < e^-64.
const shardDrawBound = 64

// generateShardCID draws connection IDs (from generate, or cryptographic
// randomness when nil) until one hashes to shard, so every packet carrying it
// routes to the shard that issued it. Each draw is a full, unmodified ID.
// Draws that miss are discarded, about n-1 per issued ID, so a generator that
// keeps state per ID (a counter, a fixed pool, an external routing table)
// should use the shared registry instead (docs/SHARDING.md).
func (r shardRouter) generateShardCID(length, shard int, generate func() ([]byte, error)) ([]byte, error) {
	if shard < 0 || shard >= r.n {
		return nil, errors.New("quic: shard out of range")
	}
	for range shardDrawBound * r.n {
		cid, err := generateLocalCID(length, generate)
		if err != nil {
			return nil, err
		}
		if r.shardOf(cid) == shard {
			return cid, nil
		}
	}
	return nil, errShardDraws
}
