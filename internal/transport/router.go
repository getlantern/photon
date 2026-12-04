package transport

import (
	"errors"
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

var ErrRouteCollision = errors.New("quic: connection routing identity collision")
var ErrRouterCapacity = errors.New("quic: connection router capacity reached")

type routeCIDState struct {
	local       *localIDs
	highest     uint64
	activeCount int
}
type connectionRoute struct {
	revision    uint64
	multipath   *pathCIDs
	paths       map[uint64]routeCIDState
	peer        netip.AddrPort
	ids         []string
	zero        bool
	local       *localIDs
	highest     uint64
	activeCount int
	synced      bool
}

// Router demultiplexes one local UDP endpoint. It is serialized by its owner,
// like Conn. Sync must follow connection events and precede transmission of
// newly issued CIDs. CID collisions must prevent transmission, not be ignored.
// Route enforces fixed peer addresses. RouteNetwork instead delivers known
// multipath CIDs from new addresses and leaves tuple validation to the Conn,
// so a CID match is not source-address validation.
type Router struct {
	resetIndex           *resetTokenIndex
	cidLength            int
	limits               *listenerLimits
	ids                  map[string]*Conn
	foreignIDs           map[string]*handoffRoute
	forwardRegistrations map[*handoffRoute]struct{}
	forwardDirty         atomic.Bool
	forwardPendingIDs    atomic.Int64
	handoff              *packetHandoff
	peers                map[netip.AddrPort]map[*Conn]struct{}
	entries              map[*Conn]connectionRoute
}

func NewRouter(cidLength, capacity int) (*Router, error) {
	if cidLength < 0 || cidLength > 20 || capacity < 1 || capacity > 65536 {
		return nil, errors.New("quic: invalid router limits")
	}
	return newRouterWithLimits(cidLength, newListenerLimits(capacity)), nil
}

// newRouterWithLimits returns a router charging its routes to limits, which
// other routers of the same listener may share.
func newRouterWithLimits(cidLength int, limits *listenerLimits) *Router {
	return &Router{cidLength: cidLength, limits: limits, ids: make(map[string]*Conn), peers: make(map[netip.AddrPort]map[*Conn]struct{}), entries: make(map[*Conn]connectionRoute)}
}

// capacity returns the route capacity, shared with any routers sharing limits.
func (r *Router) capacity() int { return int(r.limits.capacity.Load()) }

// setCapacity replaces the shared route capacity. Routes above a reduced
// capacity survive; Add succeeds again once enough are removed.
func (r *Router) setCapacity(capacity int) { r.limits.capacity.Store(int64(capacity)) }
func canonicalPeer(peer netip.AddrPort) netip.AddrPort {
	return netip.AddrPortFrom(peer.Addr().Unmap(), peer.Port())
}

// Add registers routing before the first output packet is handed to the socket.
func (r *Router) Add(c *Conn, peer netip.AddrPort) error {
	if c == nil || c.closed || !peer.IsValid() || peer.Port() == 0 {
		return errors.New("quic: invalid connection route")
	}
	if _, ok := r.entries[c]; ok {
		return ErrRouteCollision
	}
	if !r.limits.reserveRoute() {
		return ErrRouterCapacity
	}
	if len(c.config.LocalCID) != 0 && len(c.config.LocalCID) != r.cidLength {
		r.limits.releaseRoute()
		return errors.New("quic: inconsistent local CID length")
	}
	peer = canonicalPeer(peer)
	r.entries[c] = connectionRoute{peer: peer}
	c.routeSynced = routeSyncKey{}
	if err := r.Sync(c); err != nil {
		delete(r.entries, c)
		c.routeSynced = routeSyncKey{}
		r.limits.releaseRoute()
		return err
	}
	if r.peers[peer] == nil {
		r.peers[peer] = make(map[*Conn]struct{})
	}
	r.peers[peer][c] = struct{}{}
	return nil
}

// Sync atomically reflects CID issuance and retirement. Closing/draining IDs
// remain registered until the connection becomes closed. The original Initial
// routing alias remains for the connection's lifetime to prevent readmission.
func (r *Router) Sync(c *Conn) (result error) {
	// A connection whose local IDs are as this router last synced them needs
	// nothing but the reset index's own check: skip the route lookups, which
	// ran for every packet sent and received.
	if c.routeSynced.router == r && !c.closed {
		if key, ok := routeSyncKeyOf(r, c); ok && key == c.routeSynced {
			r.pruneForwardRoutes()
			if verifyRouteSync {
				if route, registered := r.entries[c]; !registered || !routeUnchanged(route, c) {
					panic("quic: route changed without its sync key changing")
				}
			}
			if r.resetIndex != nil {
				r.resetIndex.sync(c)
			}
			return nil
		}
	}
	defer func() {
		if result == nil && r.resetIndex != nil {
			if _, registered := r.entries[c]; registered {
				r.resetIndex.sync(c)
			}
		}
	}()
	r.pruneForwardRoutes()
	route, ok := r.entries[c]
	if !ok {
		return errors.New("quic: unregistered connection")
	}
	if c.closed {
		r.Remove(c)
		return nil
	}
	var highest uint64
	var count int
	if c.localIDs != nil {
		highest = c.localIDs.highest
		count = len(c.localIDs.active)
	}
	if routeUnchanged(route, c) {
		c.routeSynced, _ = routeSyncKeyOf(r, c)
		return nil
	}
	desired := make(map[string]struct{})
	if c.multipath != nil {
		for _, state := range c.multipath.paths {
			for _, id := range state.local.active {
				desired[string(id.cid)] = struct{}{}
			}
		}
	} else if c.localIDs != nil {
		for _, id := range c.localIDs.active {
			desired[string(id.cid)] = struct{}{}
		}
	}
	if c.config.Server {
		initial := c.config.OriginalDCID
		if c.config.RetrySourceCID != nil {
			initial = c.config.RetrySourceCID
		}
		desired[string(initial)] = struct{}{}
	}
	_, zero := desired[""]
	if zero && len(r.foreignIDs) > 0 {
		return ErrRouteCollision
	}
	for other := range r.peers[route.peer] {
		if other != c && (zero || r.entries[other].zero) {
			return ErrRouteCollision
		}
	}
	for id := range desired {
		if id != "" {
			for foreign := range r.foreignIDs {
				if cidPrefixesOverlap(id, foreign) {
					return ErrRouteCollision
				}
			}
			if owner := r.ids[id]; owner != nil && owner != c {
				return ErrRouteCollision
			}
		}
	}
	if route.revision == ^uint64(0) {
		return ErrRouterCapacity
	}
	for _, id := range route.ids {
		delete(r.ids, id)
	}
	route.revision++
	route.ids = nil
	route.zero = zero
	route.local, route.highest, route.activeCount, route.synced = c.localIDs, highest, count, true
	for id := range desired {
		if id != "" {
			r.ids[id] = c
			route.ids = append(route.ids, id)
		}
	}
	// Publish snapshots only after collision preflight and route commit.
	route.multipath = c.multipath
	route.paths = nil
	if c.multipath != nil {
		route.paths = make(map[uint64]routeCIDState, len(c.multipath.paths))
		for id, state := range c.multipath.paths {
			route.paths[id] = routeCIDState{local: state.local, highest: state.local.highest, activeCount: len(state.local.active)}
		}
	}
	r.entries[c] = route
	c.routeSynced, _ = routeSyncKeyOf(r, c)
	return nil
}

// routeUnchanged reports whether route still reflects c's local IDs. Local
// CID values are immutable: issuance increases highest, retirement decreases
// count, and replacing the owner changes its pointer. Marking an issued CID
// sent does not change its routing reservation. Config's Initial alias and
// the registered peer address are immutable after registration.
func routeUnchanged(route connectionRoute, c *Conn) bool {
	if !route.synced {
		return false
	}
	if c.multipath == nil {
		var highest uint64
		var count int
		if c.localIDs != nil {
			highest, count = c.localIDs.highest, len(c.localIDs.active)
		}
		return route.multipath == nil && route.local == c.localIDs && route.highest == highest && route.activeCount == count
	}
	// A multipath route has the same immutable CID invariant, independently
	// for every local-ID owner. Snapshot membership also detects path collection
	// and replacement even when the number of paths does not change.
	if route.multipath != c.multipath || len(route.paths) != len(c.multipath.paths) {
		return false
	}
	for id, state := range c.multipath.paths {
		saved, ok := route.paths[id]
		if !ok || saved.local != state.local || saved.highest != state.local.highest || saved.activeCount != len(state.local.active) {
			return false
		}
	}
	return true
}

// routeSyncKey is what Sync last found unchanged for a connection with one
// local-ID owner (routeSyncKeyOf); the zero key matches no connection.
type routeSyncKey struct {
	router    *Router
	multipath *pathCIDs
	local     *localIDs
	highest   uint64
	count     int
}

// routeSyncKeyOf is c's sync key on r, if c has a single local-ID owner: its
// own, or its one path's.
func routeSyncKeyOf(r *Router, c *Conn) (routeSyncKey, bool) {
	if c.multipath != nil {
		state, ok := c.multipath.only()
		if !ok {
			return routeSyncKey{}, false
		}
		return routeSyncKey{router: r, multipath: c.multipath, local: state.local, highest: state.local.highest, count: len(state.local.active)}, true
	}
	key := routeSyncKey{router: r, local: c.localIDs}
	if c.localIDs != nil {
		key.highest, key.count = c.localIDs.highest, len(c.localIDs.active)
	}
	return key, true
}

// verifyRouteSync makes Sync check a sync-key hit against the route; on for
// tests (reset_sync_verify_test.go's TestMain).
var verifyRouteSync bool

func (r *Router) Remove(c *Conn) {
	if r.resetIndex != nil {
		r.resetIndex.remove(c)
	}
	route, ok := r.entries[c]
	if !ok {
		return
	}
	if r.handoff != nil {
		r.handoff.revokeConnection(c)
	}
	for _, id := range route.ids {
		delete(r.ids, id)
	}
	delete(r.peers[route.peer], c)
	if len(r.peers[route.peer]) == 0 {
		delete(r.peers, route.peer)
	}
	delete(r.entries, c)
	c.routeSynced = routeSyncKey{}
	r.limits.releaseRoute()
}

// Route returns a connection and whether the datagram belongs to a reserved
// routing identity. A known CID from another address returns (nil,true): discard
// it rather than accidentally admitting a second connection on the same CID.
// Unknown datagrams return (nil,false), allowing stateless Initial admission.
// CID lookup tolerates either QUIC bit; the selected connection applies its
// local receive policy before authentication or frame processing.
func (r *Router) Route(data []byte, peer netip.AddrPort) (*Conn, bool) {
	if !peer.IsValid() || peer.Port() == 0 {
		return nil, false
	}
	return r.routeDatagram(data, pathTuple{remote: canonicalPeer(peer)}, false)
}

// RouteNetwork is for address-aware owners. A multipath CID selects only the
// connection, not address-validation authority: networkOwner must authenticate
// and enforce each path's tuple before applying frames. Legacy connections keep
// Route's fixed-peer policy. Unroutable resets are restricted to known tuples.
func (r *Router) RouteNetwork(data []byte, local, peer netip.AddrPort) (*Conn, bool) {
	tuple, err := canonicalPathTuple(local, peer)
	if err != nil {
		return nil, false
	}
	return r.routeDatagram(data, tuple, true)
}

func (r *Router) routeDatagram(data []byte, tuple pathTuple, network bool) (*Conn, bool) {
	if c, known := r.routeIdentity(data, tuple, network); known {
		return c, true
	}
	if len(data) < 21 {
		return nil, false
	}
	var found *Conn
	consider := func(c *Conn) bool {
		route, registered := r.entries[c]
		if !registered || c.closed || c.Draining() {
			return false
		}
		if network && c.multipath != nil {
			if !c.resetTupleKnown(tuple, time.Time{}) {
				return false
			}
		} else if route.peer != tuple.remote {
			return false
		}
		if !c.isStatelessReset(data) {
			return false
		}
		if found != nil {
			return true
		}
		found = c
		return false
	}
	// Ambiguity reserves the packet without selecting a connection or allowing
	// listener admission. The endpoint rechecks live eligibility before reception.
	// A single registered owner is cheaper to check directly than to hash.
	if r.resetIndex != nil && len(r.entries) > 1 {
		for c := range r.resetIndex.candidates(data) {
			if consider(c) {
				return nil, true
			}
		}
	} else if network {
		for c := range r.entries {
			if consider(c) {
				return nil, true
			}
		}
	} else {
		for c := range r.peers[tuple.remote] {
			if consider(c) {
				return nil, true
			}
		}
	}
	if found != nil && r.resetIndex.heldElsewhere(data) {
		return nil, true // ambiguous listener-wide; see heldElsewhere
	}
	return found, found != nil
}

// routingDCID returns the destination connection ID data routes by, and
// whether it has one: a short header's, sliced directly, as
// wire.ParseHeaderWithQUICBit (with the QUIC bit allowed clear) would give it
// at the cost of a full header; otherwise the parsed long header's, including
// an unknown version's. emptyLong reports a valid long header with an empty
// destination connection ID.
func routingDCID(data []byte, cidLength int) (dcid []byte, parsed, emptyLong bool) {
	if len(data) > 0 && data[0]&0x80 == 0 {
		if cidLength < 0 || cidLength > 20 || len(data) < 1+cidLength {
			return nil, false, false
		}
		return data[1 : 1+cidLength], true, false
	}
	h, err := wire.ParseHeaderWithQUICBit(data, cidLength, true)
	if err == nil || errors.Is(err, wire.ErrVersion) {
		return h.DCID, true, err == nil && len(h.DCID) == 0
	}
	return nil, false, false
}

// routeIdentity excludes reset-token hints so callers can resolve ambiguity
// across local and foreign ownership before reset reception has side effects.
func (r *Router) routeIdentity(data []byte, tuple pathTuple, network bool) (*Conn, bool) {
	dcid, parsed, emptyLong := routingDCID(data, r.cidLength)
	if parsed {
		if c := r.ids[string(dcid)]; c != nil {
			if !(network && c.multipath != nil) && r.entries[c].peer != tuple.remote {
				return nil, true
			}
			return c, true
		}
	}
	// Zero-length CID routing, like an explicit CID, takes precedence over token
	// hints so authenticated traffic cannot be diverted by its random suffix.
	// Sync forbids sharing a peer bucket with a zero-length CID owner. A
	// multi-entry bucket therefore needs no zero-CID scan.
	if peers := r.peers[tuple.remote]; len(peers) == 1 {
		for c := range peers {
			if r.entries[c].zero && len(data) > 0 && (data[0]&0x80 == 0 || emptyLong) {
				return c, true
			}
		}
	}
	return nil, false
}
