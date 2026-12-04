package transport

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"hash"
)

// resetTokenIndex is source-owner state. Map keys are secret-key HMAC values,
// never raw tokens; a candidate must still pass live tuple and constant-time
// token checks. The shared MAC and scratch space require serialized access.
type resetTokenIndex struct {
	mac         hash.Hash
	digest      [sha256.Size]byte
	token       [16]byte
	scratch     map[[sha256.Size]byte]struct{}
	tokens      map[[sha256.Size]byte]map[*Conn]struct{}
	connections map[*Conn]map[[sha256.Size]byte]struct{}
	// synced holds each connection's raw tokens as of its last sync, and raw
	// collects the current ones: sync runs about twice a packet, its result
	// depends on nothing else, and recomputing it takes an HMAC per token.
	synced map[*Conn][][16]byte
	raw    [][16]byte
	// shared, when set, learns every key this index gains or loses, as shard's,
	// so other shards of a listener can find which one holds a token.
	shared *shardResetIndex
	shard  int
}

func newResetTokenIndex() (*resetTokenIndex, error) {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, err
	}
	return newResetTokenIndexKey(key), nil
}

// newResetTokenIndexKey uses key for the token MAC. Shards of a listener share
// one key, so their indexes agree on every token's key.
func newResetTokenIndexKey(key [32]byte) *resetTokenIndex {
	index := &resetTokenIndex{
		mac:         hmac.New(sha256.New, key[:]),
		scratch:     make(map[[sha256.Size]byte]struct{}),
		tokens:      make(map[[sha256.Size]byte]map[*Conn]struct{}),
		connections: make(map[*Conn]map[[sha256.Size]byte]struct{}),
	}
	index.mac.Reset() // Precompute reusable keyed states outside packet lookup.
	return index
}

// forget drops c from key's holders, telling the shared index when the last
// one goes.
func (index *resetTokenIndex) forget(key [sha256.Size]byte, c *Conn) {
	delete(index.tokens[key], c)
	if len(index.tokens[key]) == 0 {
		delete(index.tokens, key)
	}
	if index.shared != nil {
		index.shared.remove(key, index.shard)
	}
}

func (index *resetTokenIndex) key(token []byte) [sha256.Size]byte {
	index.mac.Reset()
	_, _ = index.mac.Write(token)
	index.mac.Sum(index.digest[:0])
	return index.digest
}

func (index *resetTokenIndex) candidates(data []byte) map[*Conn]struct{} {
	if len(data) < 21 {
		return nil
	}
	return index.tokens[index.key(data[len(data)-16:])]
}

// heldElsewhere reports whether another shard of the listener also holds the
// token data ends with. A local match is then ambiguous listener-wide, as two
// matches within one owner are, whichever shard the reset happened to reach.
// It errs toward ambiguity: the other holder's address is not checked, so a
// peer reusing one token across connections loses prompt resets for them.
func (index *resetTokenIndex) heldElsewhere(data []byte) bool {
	if index == nil || index.shared == nil || len(data) < 21 {
		return false
	}
	return index.shared.heldByOthers(index.key(data[len(data)-16:]), index.shard)
}

func (index *resetTokenIndex) remove(c *Conn) {
	c.resetSynced = resetSyncKey{}
	for key := range index.connections[c] {
		index.forget(key, c)
	}
	delete(index.connections, c)
	delete(index.synced, c)
}

// verifyResetSync makes every skipped scan run anyway and check that the
// tokens are unchanged; tests set it, so a peer-ID change that misses the
// generation fails loudly.
var verifyResetSync bool

// scan collects c's current tokens into index.raw.
func (index *resetTokenIndex) scan(c *Conn) {
	index.raw = index.raw[:0]
	add := func(ids *peerIDs) {
		if ids == nil {
			return
		}
		for _, entry := range ids.active {
			if entry.used && entry.hasToken {
				index.raw = append(index.raw, entry.token)
			}
		}
	}
	if c.multipath == nil {
		add(c.peerIDs)
	} else if state, ok := c.multipath.only(); ok {
		if c.multipath.abandonment(0) == nil {
			add(state.peer)
		}
	} else {
		for id, state := range c.multipath.all() {
			if c.multipath.abandonment(id) == nil {
				add(state.peer)
			}
		}
	}
}

// resetSyncKey identifies what a one-path connection's reset tokens were read
// from: the index, the peer IDs and their generation, and whether path zero
// was abandoned.
type resetSyncKey struct {
	index      *resetTokenIndex
	peer       *peerIDs
	generation uint64
	abandoned  bool
}

// resetKeyOf returns c's key, or false for a connection with several paths,
// which is always scanned.
func resetKeyOf(index *resetTokenIndex, c *Conn) (resetSyncKey, bool) {
	if c.multipath == nil {
		if c.peerIDs == nil {
			return resetSyncKey{}, false
		}
		return resetSyncKey{index: index, peer: c.peerIDs, generation: c.peerIDs.generation}, true
	}
	state, ok := c.multipath.only()
	if !ok || state.peer == nil {
		return resetSyncKey{}, false
	}
	return resetSyncKey{index: index, peer: state.peer, generation: state.peer.generation, abandoned: c.multipath.abandonment(0) != nil}, true
}

// sameTokens reports whether a and b hold the same set of tokens, in any
// order. A connection has a handful at most.
func sameTokens(a, b [][16]byte) bool {
	return len(a) == len(b) && containsTokens(a, b) && containsTokens(b, a)
}

func containsTokens(a, b [][16]byte) bool {
	for _, token := range a {
		found := false
		for _, other := range b {
			if token == other {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func (index *resetTokenIndex) sync(c *Conn) {
	if c.closed || c.Draining() {
		index.remove(c)
		return
	}
	// A one-path connection whose peer IDs have not changed since this
	// index last synced it has the same tokens: skip the scan, which ran for
	// every packet sent.
	key, cacheable := resetKeyOf(index, c)
	if cacheable && c.resetSynced == key {
		if verifyResetSync {
			index.scan(c)
			if !sameTokens(index.synced[c], index.raw) {
				panic("quic: reset tokens changed without a peer-ID generation change")
			}
		}
		return
	}
	index.scan(c)
	if cacheable {
		defer func() { c.resetSynced = key }()
	} else {
		c.resetSynced = resetSyncKey{}
	}
	if synced, ok := index.synced[c]; ok && sameTokens(synced, index.raw) {
		return
	}
	if index.synced == nil {
		index.synced = make(map[*Conn][][16]byte)
	}
	index.synced[c] = append(index.synced[c][:0], index.raw...)
	clear(index.scratch)
	for _, token := range index.raw {
		index.token = token
		index.scratch[index.key(index.token[:])] = struct{}{}
	}
	old := index.connections[c]
	for key := range old {
		if _, ok := index.scratch[key]; !ok {
			index.forget(key, c)
			delete(old, key)
		}
	}
	for key := range index.scratch {
		if _, ok := old[key]; ok {
			continue
		}
		if old == nil {
			old = make(map[[sha256.Size]byte]struct{})
			index.connections[c] = old
		}
		if index.tokens[key] == nil {
			index.tokens[key] = make(map[*Conn]struct{})
		}
		old[key] = struct{}{}
		index.tokens[key][c] = struct{}{}
		if index.shared != nil {
			index.shared.add(key, index.shard)
		}
	}
	if len(old) == 0 {
		delete(index.connections, c)
	}
}

// Enable lazily only for a runtime that dispatches foreign CID traffic. Bootstrap
// precedes the first lookup; subsequent successful Router.Sync calls update one
// connection, including first-use tokens before packet exposure to its socket.
func (r *Router) enableResetIndex() {
	if r.resetIndex != nil {
		return
	}
	index, err := newResetTokenIndex()
	if err != nil {
		return
	} // Selection retains its complete scan fallback.
	for c := range r.entries {
		index.sync(c)
	}
	r.resetIndex = index
}
