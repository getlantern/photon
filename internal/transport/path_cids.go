package transport

import (
	"github.com/getlantern/photon/internal/recovery"

	"bytes"
	"cmp"
	"errors"
	"iter"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

var errPathCIDCapacity = errors.New("quic: path CID state capacity exhausted")

const maxPeerCIDHistory = 4096

type pathCIDState struct {
	application         *pathApplication
	local               *localIDs
	peer                *peerIDs
	statusKnown         bool
	statusSequence      uint64
	backup              bool
	localStatusKnown    bool
	localStatusSequence uint64
	localBackup         bool
}
type pathCIDBinding struct{ path, sequence uint64 }

type pathEntry struct {
	id    uint64
	state *pathCIDState
}

// pathCIDs owns CID state for negotiated multipath, serialized by the connection
// owner. Creating CID state does not initiate or validate a network path. The
// engine must queue abandonment frames and manage packet numbers and recovery.
// All CID mutations must go through this table once it owns the connection.
// Capacity errors are local resource failures, not peer protocol violations.
type pathCIDs struct {
	// heardUnchecked is when the last packet came in on a path without a
	// running size check (heardOnPath).
	heardUnchecked time.Time
	// mtuPairs remembers confirmed packet sizes by address pair (mtu_pairs.go).
	mtuPairs []mtuPairSize
	// reinjectEpoch counts losses that left reinjected data with a single
	// copy; a reinjection cursor from an earlier epoch starts over.
	reinjectEpoch uint64
	// baseOnly uses path-zero ownership without negotiating multipath wire frames.
	baseOnly bool
	// congestionControl selects new paths' congestion controllers.
	congestionControl recovery.Algorithm
	// highestInitiated is client-local; receive order may differ across paths.
	highestInitiated uint64
	paths            map[uint64]*pathCIDState
	// order lists paths as setPath added them, for loops that visit every
	// path: ranging over a map costs far more than over a slice, and the
	// engine visits every path several times per packet. It is replaced,
	// never changed in place, so a walk in progress keeps its view, and
	// version tells the walk when to check that view against paths.
	order   []pathEntry
	version uint64
	// zero is paths[0], cached: only() runs several times per packet sent,
	// and every write to paths goes through setPath or deletePath.
	zero                              *pathCIDState
	localTemplate                     *localIDs
	abandoned                         map[uint64]*pathAbandonment
	localMax, peerMax, initialPeerMax uint64
	localLimit, peerLimit             uint64
	capacity                          int
	// Retained bindings detect reuse even after rotation, and let a Packet
	// Too Big that quotes a retired CID find its path while its binding is
	// kept. Both maps
	// have the same bounded cardinality and are never sized from a peer's
	// path ID: evictPeerHistory drops retired bindings to make room.
	peerHistory map[pathCIDBinding]peerID
	peerByCID   map[string]pathCIDBinding
	// advertisedThrough is the highest path ID whose CIDs advertiseNewPaths
	// has issued or skipped (path_limits.go).
	advertisedThrough uint64
	// skippedThrough is the highest path ID below highestInitiated that
	// abandonSkippedPaths has abandoned or found in use (path_initiate.go).
	skippedThrough uint64
	// limitsDeferred says a MAX_PATH_ID, CID advertisement or skipped
	// abandonment waits for send-buffer room or a path; an ACK retries it.
	limitsDeferred bool
	// released counts abandoned path IDs whose state is gone; limitStale
	// says it must be counted again (stop and deletePath change it).
	released   uint64
	limitStale bool
	// pathsBlockedAt records the PATHS_BLOCKED last sent, so a waiting
	// OpenPath sends it once per peer maximum.
	pathsBlockedAt   uint64
	pathsBlockedSent bool
	// rescueDue has output passes move data off silent paths. Set when a path
	// falls silent, until none is.
	rescueDue bool
	// cidsBlocked maps each path ID waiting for the peer's CIDs to the next
	// sequence its PATH_CIDS_BLOCKED named; initiated and abandoned IDs are
	// dropped, so it holds at most the IDs open to the peer.
	cidsBlocked map[uint64]uint64
}

func newPathCIDs(localCID, peerCID []byte, localMax, peerMax, localLimit, peerLimit uint64, capacity int) (*pathCIDs, error) {
	if len(localCID) < 1 || len(localCID) > 20 || len(peerCID) < 1 || len(peerCID) > 20 || localMax > 1<<32-1 || peerMax > 1<<32-1 || localLimit < 2 || localLimit > wire.MaxVarint || peerLimit < 2 || peerLimit > wire.MaxVarint || capacity < 1 || capacity > 64 {
		return nil, errors.New("quic: invalid multipath CID configuration")
	}
	local, peer := newLocalIDs(localCID), newPeerIDs(peerCID, localLimit)
	binding := pathCIDBinding{}
	zero := &pathCIDState{local: local, peer: peer}
	return &pathCIDs{localTemplate: &localIDs{length: local.length, ids: local.ids}, abandoned: make(map[uint64]*pathAbandonment), paths: map[uint64]*pathCIDState{0: zero}, order: []pathEntry{{0, zero}}, zero: zero, localMax: localMax, peerMax: peerMax, initialPeerMax: peerMax, localLimit: localLimit, peerLimit: peerLimit, capacity: capacity, peerHistory: map[pathCIDBinding]peerID{binding: peer.active[0]}, peerByCID: map[string]pathCIDBinding{string(peerCID): binding}}, nil
}

func pathCIDViolation(typ uint64, reason string) error {
	return &TransportError{Code: 0xa, FrameType: typ, Reason: reason}
}

// prepare returns new, uncommitted state so invalid frames cannot consume slots.
func (p *pathCIDs) prepare(id uint64) (*pathCIDState, error) {
	if p.abandonment(id) != nil {
		return nil, errPathAbandoned
	}
	if s := p.path(id); s != nil {
		return s, nil
	}
	if len(p.paths) >= p.capacity {
		return nil, errPathCIDCapacity
	}
	local, err := newPathLocalIDs(p.localTemplate)
	if err != nil {
		return nil, err
	}
	return &pathCIDState{local: local, peer: newPathPeerIDs(p.localLimit)}, nil
}

// receiveNew accepts both base NEW_CONNECTION_ID (path zero) and its multipath
// counterpart. Retirements are returned with explicit path IDs for the sender.
func (p *pathCIDs) receiveNew(frame wire.Frame) ([]wire.PathRetireConnectionIDFrame, error) {
	var id uint64
	var f wire.NewConnectionIDFrame
	switch v := frame.(type) {
	case wire.NewConnectionIDFrame:
		f = v
	case wire.PathNewConnectionIDFrame:
		id = v.PathID
		f = v.NewConnectionIDFrame
	default:
		return nil, errors.New("quic: expected new connection ID frame")
	}
	typ := frame.Type()
	if id > p.localMax {
		return nil, pathCIDViolation(typ, "connection ID path exceeds advertised maximum")
	}
	if len(f.ConnectionID) < 1 || len(f.ConnectionID) > 20 || f.Sequence > wire.MaxVarint || f.RetirePriorTo > f.Sequence {
		return nil, &TransportError{Code: 7, FrameType: typ, Reason: "invalid connection ID frame"}
	}
	if p.abandonment(id) != nil {
		return nil, nil
	}
	binding := pathCIDBinding{id, f.Sequence}
	key := string(f.ConnectionID)
	if prior, ok := p.peerByCID[key]; ok && prior != binding {
		return nil, pathCIDViolation(typ, "connection ID reused across sequences or paths")
	}
	old, known := p.peerHistory[binding]
	if known && (!bytes.Equal(old.cid, f.ConnectionID) || (old.hasToken && old.token != f.StatelessResetToken)) {
		return nil, pathCIDViolation(typ, "connection ID binding changed")
	}
	if !known && len(p.peerHistory) >= maxPeerCIDHistory && !p.evictPeerHistory() {
		return nil, errPathCIDCapacity
	}
	s, err := p.prepare(id)
	if err != nil {
		return nil, err
	}
	retired, err := s.peer.addWithType(f, typ)
	if err != nil {
		return nil, err
	}
	p.setPath(id, s)
	p.peerHistory[binding] = peerID{cid: clone(f.ConnectionID), token: f.StatelessResetToken, hasToken: true}
	p.peerByCID[key] = binding
	out := make([]wire.PathRetireConnectionIDFrame, 0, len(retired))
	for _, seq := range retired {
		out = append(out, wire.PathRetireConnectionIDFrame{PathID: id, Sequence: seq})
	}
	return out, nil
}

// evictPeerHistory makes room in a full history by dropping bindings no
// longer active, lowest sequence first, until half the history is free or
// only active bindings remain. It reports whether it dropped any. Halving
// keeps the sweep's cost amortised across the frames that refill it. A
// peer that later reuses an evicted CID goes undetected, which RFC 9000
// §19.15 allows: detecting reuse is a MAY. A repeat of an evicted binding's
// frame is still answered, from the path's retirement floor.
func (p *pathCIDs) evictPeerHistory() bool {
	var retired []pathCIDBinding
	for b := range p.peerHistory {
		if s := p.paths[b.path]; s != nil {
			if _, ok := s.peer.active[b.sequence]; ok {
				continue
			}
		}
		retired = append(retired, b)
	}
	if len(retired) == 0 {
		return false
	}
	slices.SortFunc(retired, func(a, b pathCIDBinding) int {
		return cmp.Or(cmp.Compare(a.sequence, b.sequence), cmp.Compare(a.path, b.path))
	})
	n := min(len(retired), len(p.peerHistory)-maxPeerCIDHistory/2)
	for _, b := range retired[:n] {
		key := string(p.peerHistory[b].cid)
		if p.peerByCID[key] == b {
			delete(p.peerByCID, key)
		}
		delete(p.peerHistory, b)
	}
	return true
}

func (p *pathCIDs) issue(id uint64) ([]wire.PathNewConnectionIDFrame, error) {
	return p.issueWith(id, (*localIDs).issue)
}

// renew replaces every ID issued for path id (localIDs.renew).
func (p *pathCIDs) renew(id uint64) ([]wire.PathNewConnectionIDFrame, error) {
	return p.issueWith(id, (*localIDs).renew)
}

func (p *pathCIDs) issueWith(id uint64, issue func(*localIDs, uint64) ([]wire.NewConnectionIDFrame, error)) ([]wire.PathNewConnectionIDFrame, error) {
	if id > min(p.localMax, p.peerMax) {
		return nil, errors.New("quic: path exceeds negotiated CID issuance limits")
	}
	s, err := p.prepare(id)
	if err != nil {
		return nil, err
	}
	frames, err := issue(s.local, p.peerLimit)
	if len(frames) > 0 {
		p.setPath(id, s)
	}
	out := make([]wire.PathNewConnectionIDFrame, 0, len(frames))
	for _, f := range frames {
		out = append(out, wire.PathNewConnectionIDFrame{PathID: id, NewConnectionIDFrame: f})
	}
	return out, err
}

func (p *pathCIDs) markSent(id, sequence uint64) {
	if p.abandonment(id) != nil {
		return
	}
	if s := p.path(id); s != nil {
		s.local.markSent(sequence)
	}
}

func (p *pathCIDs) receiveRetire(frame wire.Frame, packetDCID []byte) (bool, error) {
	var id, seq uint64
	switch f := frame.(type) {
	case wire.RetireConnectionIDFrame:
		seq = f.Sequence
	case wire.PathRetireConnectionIDFrame:
		id = f.PathID
		seq = f.Sequence
	default:
		return false, errors.New("quic: expected retire connection ID frame")
	}
	if id > p.localMax {
		return false, pathCIDViolation(frame.Type(), "retirement path exceeds advertised maximum")
	}
	if p.abandonment(id) != nil {
		return false, nil
	}
	s := p.path(id)
	if s == nil {
		return false, pathCIDViolation(frame.Type(), "retirement for unissued path CID")
	}
	return s.local.retireWithType(seq, packetDCID, frame.Type())
}

// lookupLocal returns a path only for a sent, active destination CID. The caller
// must authenticate the packet using this path's nonce/packet-number context.
func (p *pathCIDs) lookupLocal(cid []byte) (uint64, bool) {
	if s, ok := p.only(); ok {
		return 0, s.local.accept(cid)
	}
	for id, s := range p.all() {
		if s.local.accept(cid) {
			return id, true
		}
	}
	return 0, false
}

func (p *pathCIDs) updatePeerMaximum(f wire.MaxPathIDFrame) error {
	if f.Maximum > 1<<32-1 || f.Maximum < p.initialPeerMax {
		return pathCIDViolation(f.Type(), "invalid maximum path ID")
	}
	p.peerMax = max(p.peerMax, f.Maximum)
	return nil
}

// only returns path zero when it is the connection's only path, as in base
// mode, so a loop over paths run for every packet can look it up instead of
// iterating the map.
func (p *pathCIDs) only() (*pathCIDState, bool) {
	if !p.baseOnly || len(p.paths) != 1 {
		return nil, false
	}
	state := p.zero
	if verifyPathZero && state != p.paths[0] {
		panic("quic: paths written without setPath or deletePath")
	}
	return state, state != nil
}

// verifyPathZero makes only() check its cached path zero against the map;
// tests set it, so a write that bypasses setPath or deletePath fails loudly.
var verifyPathZero bool

// path returns id's path, or nil. Path zero, the only path of most
// connections, comes from its cached pointer rather than the map: a packet
// looks paths up dozens of times.
func (p *pathCIDs) path(id uint64) *pathCIDState {
	if id == 0 {
		if verifyPathZero && p.zero != p.paths[0] {
			panic("quic: paths written without setPath or deletePath")
		}
		return p.zero
	}
	return p.paths[id]
}

// abandonment returns id's abandonment, or nil. Most connections never
// abandon a path, and an empty map is checked without a lookup.
func (p *pathCIDs) abandonment(id uint64) *pathAbandonment {
	if len(p.abandoned) == 0 {
		return nil
	}
	return p.abandoned[id]
}

func (p *pathCIDs) setPath(id uint64, s *pathCIDState) {
	// prepare returns an existing path's own state, so committing a CID or
	// status update stores the same pointer again. A walk in progress sees
	// those field changes through the pointer it holds; nothing to copy.
	if old, ok := p.paths[id]; ok && old == s {
		return
	}
	p.paths[id] = s
	if id == 0 {
		p.zero = s
	}
	order := make([]pathEntry, 0, len(p.order)+1)
	replaced := false
	for _, e := range p.order {
		if e.id == id {
			e.state, replaced = s, true
		}
		order = append(order, e)
	}
	if !replaced {
		order = append(order, pathEntry{id, s})
	}
	p.order = order
	p.version++
}

func (p *pathCIDs) deletePath(id uint64) {
	delete(p.paths, id)
	p.limitStale = true
	if id == 0 {
		p.zero = nil
	}
	order := make([]pathEntry, 0, len(p.order))
	for _, e := range p.order {
		if e.id != id {
			order = append(order, e)
		}
	}
	p.order = order
	p.version++
}

// all yields every path, as ranging over paths would: a path deleted during
// the walk is not yielded after its deletion, a replaced one is yielded with
// its new state, and one added during the walk may not be yielded at all.
// Unlike a map, the order is the order paths were added.
func (p *pathCIDs) all() iter.Seq2[uint64, *pathCIDState] {
	return func(yield func(uint64, *pathCIDState) bool) {
		if verifyPathZero && len(p.order) != len(p.paths) {
			panic("quic: paths written without setPath or deletePath")
		}
		version := p.version
		for _, e := range p.order {
			state := e.state
			if p.version != version {
				var ok bool
				if state, ok = p.paths[e.id]; !ok {
					continue
				}
			}
			if !yield(e.id, state) {
				return
			}
		}
	}
}
