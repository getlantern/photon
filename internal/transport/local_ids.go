package transport

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/getlantern/photon/internal/wire"
)

// localIDs owns IDs issued to the peer. Router.Sync reflects this active set;
// the connection engine also checks it directly.
type localIDs struct {
	generate func() ([]byte, error)
	resetKey *ResetKey
	// Authenticated established-tuple use, bounded by the active CID set.
	observed map[uint64]pathTuple
	// noted is the last (sequence, tuple) noteReceived recorded in observed:
	// most packets repeat it. Retiring a sequence needn't clear it, since
	// sequences are never reused and a retired one no longer matches.
	notedSeq   uint64
	notedTuple pathTuple
	noted      bool
	active     map[uint64]peerID
	sent       map[uint64]bool
	highest    uint64
	// retireBefore is the retire_prior_to every new ID carries (renew).
	retireBefore uint64
	issued       bool
	ids          *cidRegistry // shared by every path
	length       int
	// matchCID and matchSeq are the last connection ID match found, and
	// matchValid whether they still hold. A peer keeps using one ID, so
	// match compares it first: one byte comparison per packet instead of a
	// walk of the active set, or two map lookups. Only removing an entry or
	// replacing its CID can make a cached match wrong, and each such write
	// (retirement, the preferred address) clears matchValid (forgetMatch);
	// adding entries or sent flags can't. CIDs are never modified in place.
	matchCID   []byte
	matchSeq   uint64
	matchValid bool
}

// verifyLocalMatch makes every cached match check the maps it stands for, so
// a write that skips forgetMatch fails a test. Tests set it (TestMain).
var verifyLocalMatch bool

// forgetMatch clears match's cached result; a write that removes an entry
// from active or sent, or replaces an entry's CID, calls it.
func (l *localIDs) forgetMatch() { l.matchCID, l.matchValid = nil, false }

// cidRegistry keeps a connection's issued CIDs distinct, for every path, as
// RFC 9000 Section 5.1 requires. Photon's own CIDs come from a stream that
// can't repeat one (cid_stream.go), so it remembers only the few issued
// outside it: the handshake's, and a preferred address's. A CID from an
// application's generator, whose contract is to be unique, is remembered,
// and the connection stops issuing at 4,096 rather than trust it further;
// a one-byte CID has only 256 values, all remembered.
type cidRegistry struct {
	issued map[string]struct{}
	stream *cidStream
	// routers are those owner is registered with: a CID one of them holds
	// for another connection would fail its sync and close owner, so
	// issuance skips it (taken). Admission registers the endpoint's router
	// before the admitting Initial issues any CID. Owner goroutine only.
	owner   *Conn
	routers []*Router
}

// taken reports a CID that a router owner is registered with holds for
// another connection, or a foreign route's prefix covers.
func (r *cidRegistry) taken(cid []byte) bool {
	for _, router := range r.routers {
		if router.cidTaken(r.owner, cid) {
			return true
		}
	}
	return false
}

func (r *cidRegistry) addRouter(router *Router, owner *Conn) {
	if !slices.Contains(r.routers, router) {
		r.owner = owner
		r.routers = append(slices.Clip(r.routers), router)
	}
}

func (r *cidRegistry) removeRouter(router *Router) {
	if i := slices.Index(r.routers, router); i >= 0 {
		r.routers = slices.Delete(slices.Clone(r.routers), i, i+1)
	}
}

// rememberedIDs bounds the CIDs a registry without a stream remembers.
const rememberedIDs = 4096

func newCIDRegistry(initial []byte) *cidRegistry {
	r := &cidRegistry{issued: map[string]struct{}{}}
	if len(initial) > 0 {
		r.issued[string(initial)] = struct{}{}
	}
	return r
}

// clone copies the registry for issuance that may yet be rolled back.
func (r *cidRegistry) clone() *cidRegistry {
	c := &cidRegistry{issued: maps.Clone(r.issued), owner: r.owner, routers: r.routers}
	if r.stream != nil {
		stream := *r.stream
		c.stream = &stream
	}
	return c
}

// adopt takes staged's state, keeping r the object every path shares.
func (r *cidRegistry) adopt(staged *cidRegistry) {
	r.issued = staged.issued
	if staged.stream != nil {
		*r.stream = *staged.stream
	}
	r.owner, r.routers = staged.owner, staged.routers
}

func (r *cidRegistry) contains(cid []byte) bool {
	_, ok := r.issued[string(cid)]
	return ok
}

// remember records a CID issued outside the stream.
func (r *cidRegistry) remember(cid []byte) { r.issued[string(cid)] = struct{}{} }

// remainingLifetime is how many more CIDs the connection can ever issue.
func (l *localIDs) remainingLifetime() int {
	if s := l.ids.stream; s != nil {
		// The stream skips IDs equal to remembered ones, so those many of
		// its values may never be issued.
		return max(s.remaining()-len(l.ids.issued), 0)
	}
	maxIDs := rememberedIDs
	if l.length == 1 {
		maxIDs = 256
	}
	return maxIDs - len(l.ids.issued)
}

// issueTarget is how many CIDs issue keeps active for a peer whose active
// limit is peerLimit.
func issueTarget(peerLimit uint64) uint64 { return min(peerLimit, 4) }

func newLocalIDs(initial []byte) *localIDs {
	return &localIDs{active: map[uint64]peerID{0: {cid: clone(initial)}}, length: len(initial), issued: true, sent: map[uint64]bool{0: true}, ids: newCIDRegistry(initial)}
}

// newPathLocalIDs shares the connection's lifetime uniqueness registry. The
// caller serializes issuance across paths. Each path starts at sequence zero;
// path creation itself neither issues nor marks a CID as sent.
func newPathLocalIDs(initial *localIDs) (*localIDs, error) {
	if initial == nil || initial.length < 1 || initial.length > 20 || initial.ids == nil {
		return nil, errors.New("quic: multipath requires a nonzero connection ID")
	}
	return &localIDs{active: make(map[uint64]peerID), sent: make(map[uint64]bool), length: initial.length, ids: initial.ids, resetKey: initial.resetKey, generate: initial.generate}, nil
}

func (l *localIDs) issue(peerLimit uint64) ([]wire.NewConnectionIDFrame, error) {
	if l.length == 0 {
		return nil, nil
	}
	// Four is a local issuance policy, not a receive-side restriction. The peer
	// may advertise more capacity without forcing us to allocate that many IDs.
	target := issueTarget(peerLimit)
	var frames []wire.NewConnectionIDFrame
	for l.current() < target {
		// Bound lifetime uniqueness history. Issuance is optional; preserve
		// existing active IDs rather than reusing a retired ID or growing
		// memory without limit.
		// A stream's own exhaustion stops it (draw): its budget leaves
		// out remembered IDs it may already have skipped.
		if l.ids.stream == nil && l.remainingLifetime() <= 0 {
			return frames, nil
		}
		if l.issued && l.highest == wire.MaxVarint {
			return nil, errors.New("quic: connection ID sequence exhausted")
		}
		var id peerID
		id.hasToken = true
		if stream := l.ids.stream; stream != nil {
			// A stream ID can repeat none of the stream's; skip one that
			// equals a CID issued outside it, or one another connection
			// holds. Bounded: routes covering nearly every ID could make
			// the search run on, so past the bound this round issues no
			// more, as the random search does after 16 tries.
			for skipped := 0; ; skipped++ {
				if skipped == cidStreamDraws {
					return frames, nil
				}
				cid, ok, err := stream.draw()
				if err != nil {
					return nil, err
				}
				if !ok {
					return frames, nil // spent, or no ID accept takes
				}
				if !l.ids.contains(cid) && !l.ids.taken(cid) {
					id.cid = cid
					break
				}
			}
		} else {
			unique := false
			for tries := 0; tries < 16; tries++ {
				var err error
				id.cid, err = generateLocalCID(l.length, l.generate)
				if err != nil {
					return nil, err
				}
				// Photon's own random IDs (one-byte ones, which have no
				// stream) also skip IDs another connection holds; an
				// application generator's contract covers its own.
				if !l.ids.contains(id.cid) && (l.generate != nil || !l.ids.taken(id.cid)) {
					unique = true
					break
				}
			}
			if !unique {
				if l.generate != nil {
					return nil, errors.New("quic: generator repeated previously issued CID")
				}
				return frames, nil // Keep active IDs if the bounded uniqueness search is exhausted.
			}
			l.ids.remember(id.cid)
		}
		if l.resetKey != nil {
			id.token = l.resetKey.token(id.cid)
		} else if _, err := rand.Read(id.token[:]); err != nil {
			return nil, err
		}
		if l.issued {
			l.highest++
		}
		l.issued = true
		l.active[l.highest] = id
		frames = append(frames, wire.NewConnectionIDFrame{Sequence: l.highest, RetirePriorTo: l.retireBefore, ConnectionID: clone(id.cid), StatelessResetToken: id.token})
	}
	return frames, nil
}

// current counts the active IDs the peer hasn't been told to retire.
func (l *localIDs) current() (n uint64) {
	for seq := range l.active {
		if seq >= l.retireBefore {
			n++
		}
	}
	return n
}

// renew issues a new set of IDs and has the peer retire all earlier ones
// (retire_prior_to, RFC 9000 §5.1.2). It does nothing, as that section asks,
// while the peer still has any to retire from the last time.
func (l *localIDs) renew(peerLimit uint64) ([]wire.NewConnectionIDFrame, error) {
	for seq := range l.active {
		if seq < l.retireBefore {
			return nil, nil
		}
	}
	if l.ids.stream == nil && l.remainingLifetime() < 2 {
		return nil, nil // an application's generator can't take an ID back
	}
	before, shared := l.retireBefore, l.ids
	l.retireBefore, l.ids = l.highest+1, shared.clone()
	frames, err := l.issue(peerLimit)
	staged := l.ids
	l.ids = shared
	if len(frames) < 2 {
		// Too few to answer a move with, one being for the address in use:
		// keep those there are, and the last for an ID the peer retires.
		for _, f := range frames {
			delete(l.active, f.Sequence)
			l.highest--
		}
		l.retireBefore = before
		return nil, err
	}
	shared.adopt(staged)
	return frames, err
}

func (l *localIDs) retire(sequence uint64, packetDCID []byte) (bool, error) {
	return l.retireWithType(sequence, packetDCID, 0x19)
}

// retirePath operates on the path state selected by the caller from f.PathID.
func (l *localIDs) retirePath(f wire.PathRetireConnectionIDFrame, packetDCID []byte) (bool, error) {
	return l.retireWithType(f.Sequence, packetDCID, f.Type())
}

func (l *localIDs) retireWithType(sequence uint64, packetDCID []byte, frameType uint64) (bool, error) {
	bad := func(reason string) (bool, error) {
		return false, &TransportError{Code: 0xa, FrameType: frameType, Reason: reason}
	}
	if l.length == 0 {
		return bad("retirement with zero-length connection ID")
	}
	if !l.issued || sequence > l.highest {
		return bad("retirement of unissued connection ID")
	}
	id, ok := l.active[sequence]
	if !ok {
		return false, nil
	}
	if bytes.Equal(id.cid, packetDCID) {
		return bad("retirement of packet destination connection ID")
	}
	if !l.sent[sequence] {
		return bad("retirement of unsent connection ID")
	}
	delete(l.sent, sequence)
	delete(l.active, sequence)
	l.forgetMatch()
	delete(l.observed, sequence)
	return true, nil
}

func (l *localIDs) accept(cid []byte) bool {
	_, ok := l.match(cid)
	return ok
}

// match returns the sequence number of the sent active ID equal to cid.
func (l *localIDs) match(cid []byte) (uint64, bool) {
	if l.matchValid && bytes.Equal(l.matchCID, cid) {
		if verifyLocalMatch {
			if id, ok := l.active[l.matchSeq]; !ok || !l.sent[l.matchSeq] || !bytes.Equal(id.cid, cid) {
				panic(fmt.Sprintf("quic: cached connection ID match %d no longer holds", l.matchSeq))
			}
		}
		return l.matchSeq, true
	}
	for seq, id := range l.active {
		if l.sent[seq] && bytes.Equal(id.cid, cid) {
			l.matchCID, l.matchSeq, l.matchValid = id.cid, seq, true
			return seq, true
		}
	}
	return 0, false
}
func (l *localIDs) markSent(sequence uint64) {
	if _, ok := l.active[sequence]; ok {
		l.sent[sequence] = true
	}
}

// unusedByPeer returns the frames that issued path id's IDs the peer hasn't
// used, for a migration probe or its answer to repeat (sealMigrationProbe).
// NEW_CONNECTION_ID is a probing frame (RFC 9000 §9.1), PATH_NEW_CONNECTION_ID
// isn't.
func (l *localIDs) unusedByPeer(id uint64, nonProbing bool) []wire.Frame {
	if id != 0 && !nonProbing {
		return nil
	}
	var frames []wire.Frame
	for _, seq := range slices.Sorted(maps.Keys(l.active)) {
		cid := l.active[seq]
		if _, used := l.observed[seq]; used || !cid.hasToken || seq < l.retireBefore {
			continue
		}
		f := wire.NewConnectionIDFrame{Sequence: seq, RetirePriorTo: l.retireBefore, ConnectionID: cid.cid, StatelessResetToken: cid.token}
		if id == 0 {
			frames = append(frames, f)
		} else {
			frames = append(frames, wire.PathNewConnectionIDFrame{PathID: id, NewConnectionIDFrame: f})
		}
	}
	return frames
}

// noteReceived records authenticated use only after established-tuple admission.
func (l *localIDs) noteReceived(cid []byte, tuple pathTuple) {
	seq, ok := l.match(cid)
	if !ok {
		return
	}
	if l.noted && l.notedSeq == seq && l.notedTuple == tuple {
		return
	}
	if l.observed == nil {
		l.observed = make(map[uint64]pathTuple)
	}
	l.observed[seq] = tuple
	l.notedSeq, l.notedTuple, l.noted = seq, tuple, true
}

func (l *localIDs) receivedOn(cid []byte, tuple pathTuple) bool {
	for seq, id := range l.active {
		if l.sent[seq] && bytes.Equal(id.cid, cid) {
			observed, ok := l.observed[seq]
			return ok && observed == tuple
		}
	}
	return false
}

// noteAuthenticated retains pre-handoff CID evidence without inventing a tuple.
// Initial packets must not call this: their protection keys are publicly derived.
func (l *localIDs) noteAuthenticated(cid []byte) {
	seq, ok := l.match(cid)
	if !ok {
		return
	}
	if l.observed == nil {
		l.observed = make(map[uint64]pathTuple)
	}
	if _, exists := l.observed[seq]; !exists {
		l.observed[seq] = pathTuple{}
	}
}

// bindAuthenticated assigns only previously authenticated evidence to the
// owner's fixed handshake tuple. Issued-but-unused CIDs gain no evidence.
func (l *localIDs) bindAuthenticated(tuple pathTuple) {
	for seq, observed := range l.observed {
		if observed == (pathTuple{}) {
			if _, active := l.active[seq]; active && l.sent[seq] {
				l.observed[seq] = tuple
			}
		}
	}
}

// reservePreferred installs the server's transport-parameter CID as sequence 1
// before any ordinary issuance. The owner must reserve this CID in its routers
// before sending the TLS flight and keep the advertised address serviceable.
// It has the same issued/sent status as the initial handshake CID.
func (l *localIDs) reservePreferred(address *wire.PreferredAddress) error {
	if address == nil {
		return nil
	}
	if l == nil || !l.issued || l.highest != 0 || len(l.active) != 1 || l.length == 0 || l.length > 20 || len(address.ConnectionID) != l.length {
		return errors.New("quic: preferred CID requires fresh fixed-length handshake IDs")
	}
	if l.ids.contains(address.ConnectionID) {
		return errors.New("quic: preferred CID reuses an issued connection ID")
	}
	l.active[1] = peerID{cid: clone(address.ConnectionID), token: address.StatelessResetToken, hasToken: true}
	l.sent[1] = true
	l.forgetMatch()
	l.ids.remember(address.ConnectionID)
	l.highest = 1
	return nil
}
