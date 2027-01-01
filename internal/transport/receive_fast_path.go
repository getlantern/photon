package transport

import (
	"errors"
	"fmt"
	"net/netip"
	"time"
)

// The owner's fast path for established flows (docs/RECEIVE_FAST_PATH.md).
// The owner remembers the last short-header datagram the generic chain
// routed to a connection that authenticated it. A datagram with the same
// addresses and destination CID, while nothing the routing read has changed,
// skips the routing (stage 1). A flow with a network owner then goes to
// receiveFlow, which calls the owner directly and runs the endpoint's sync
// only when it could act (stage 2), with receiveKnownDatagram's accounting
// and reset fallback; one without an owner goes to receiveKnownDatagram,
// the generic chain's known-connection branch.

// flowEntry is the remembered flow, and what its routing depended on.
type flowEntry struct {
	conn           *Conn
	owner          *networkOwner // e.networks[conn] when remembered; nil: none bound
	local, peer    netip.AddrPort
	dcid           [20]byte
	n              int
	idsVersion     uint64
	socketsVersion uint64
	locals, v6Only int
}

// fastFlow reports whether p belongs to the remembered flow, with the
// routing that sent its flow there still valid: then the generic chain's
// forwarding, raw capture, socket coverage and router lookups would all
// give the same answer.
func (s *UDPServer) fastFlow(p *receivedUDP) bool {
	f := &s.flow
	c := f.conn
	if c == nil || c.closed || p.err != nil || p.forwarded || p.tooBig != nil {
		return false
	}
	e, data := s.endpoint, p.data
	r := e.router
	if len(data) == 0 || data[0]&0x80 != 0 || len(data) < 1+f.n {
		return false // only short headers; the CID length is the router's
	}
	if p.local != f.local || p.peer != f.peer || string(data[1:1+f.n]) != string(f.dcid[:f.n]) {
		return false
	}
	if r.idsVersion != f.idsVersion || e.socketsVersion != f.socketsVersion || len(e.locals) != f.locals || len(e.v6Only) != f.v6Only {
		return false
	}
	if e.closed || e.networks == nil || len(r.foreignIDs) != 0 || len(r.forwardRegistrations) != 0 {
		return false
	}
	// captureNonQUIC takes a short header only with the QUIC bit clear.
	if s.nonQUIC != nil && data[0]&0x40 == 0 {
		return false
	}
	return true
}

// rememberFlow records p's flow after the generic chain routed it to c and c
// authenticated it, when the fast path could serve its successors.
func (s *UDPServer) rememberFlow(c *Conn, p *receivedUDP) {
	e, data := s.endpoint, p.data
	r := e.router
	n := r.cidLength
	if c == nil || c.closed || n <= 0 || n > 20 || len(data) < 1+n || data[0]&0x80 != 0 || e.networks == nil || len(r.foreignIDs) != 0 || len(r.forwardRegistrations) != 0 {
		s.flow = flowEntry{}
		return
	}
	// Receiving can change the routing it was routed by: a retirement applied
	// at path activation can unregister this very CID. Remember the flow only
	// if its CID still routes to c now.
	if r.lookupID(data[1:1+n]) != c {
		s.flow = flowEntry{}
		return
	}
	f := flowEntry{conn: c, owner: e.networks[c], local: p.local, peer: p.peer, n: n, idsVersion: r.idsVersion, socketsVersion: e.socketsVersion, locals: len(e.locals), v6Only: len(e.v6Only)}
	copy(f.dcid[:], data[1:1+n])
	s.flow = f
}

// forgetFlow drops the remembered flow if it is c's: a removed connection
// stays reachable through nothing.
func (s *UDPServer) forgetFlow(c *Conn) {
	if s.flow.conn == c {
		s.flow = flowEntry{}
	}
}

// receiveFlow is receiveKnownDatagram for the fast path (stage 2): it uses
// the flow's network owner without looking it up again, and runs the
// endpoint's sync only when syncNeeded says it could act. Everything else is
// receiveKnownDatagram's, failure handling included.
func (e *ServerEndpoint) receiveFlow(f *flowEntry, data []byte, local, peer netip.AddrPort, now time.Time, marking ECN) (*Conn, error) {
	c := f.conn
	// The owner can't have changed: Remove, which deletes it, also drops
	// the flow (onRemove), and bindLearnedOwner only fills a missing one,
	// which a flow without an owner leaves to the generic call.
	if f.owner == nil {
		return e.receiveKnownDatagram(c, data, local, peer, now, marking)
	}
	e.routedAuthenticated = false
	before := c.authenticatedPackets
	err := f.owner.receiveECN(data, local, peer, now, marking)
	authenticated := c.authenticatedPackets != before
	if authenticated {
		e.authenticatedDatagrams++
	} else {
		e.rejected(c)
	}
	if e.syncNeeded(c) {
		if syncErr := e.syncAt(c, now); syncErr != nil {
			err = syncErr
		}
	} else {
		e.syncsSkipped++
		if verifySyncSkip {
			e.verifySkippedSync(c, now)
		}
	}
	if !authenticated && !errors.Is(err, ErrStatelessReset) {
		if reset, resetErr := e.receiveResetFallback(data, local, peer, now, marking, c); reset != nil {
			return reset, resetErr
		}
		return c, err
	}
	e.routedAuthenticated = authenticated
	return c, err
}

// syncNeeded reports whether the endpoint's sync after a receive (syncAt)
// could act for c. Each test mirrors one of its actions; while none holds,
// every one of them would be a no-op.
func (e *ServerEndpoint) syncNeeded(c *Conn) bool {
	switch {
	case c.err != nil || c.closed || c.Closing() || c.Draining():
		return true // onTerminal, Remove, removeReady, the reset index's removal
	case c.routeSync.router != e.router || !c.routeSync.matches(c):
		return true // router.Sync would rewrite the route
	case len(e.router.forwardRegistrations) != 0:
		return true // router.Sync prunes forward routes
	}
	if index := e.router.resetIndex; index != nil {
		if verifyResetSync {
			return true // tests: the index re-verifies its cache on every sync
		}
		if key, ok := resetKeyOf(index, c); !ok || key != c.resetSynced {
			return true // the reset index would rescan the peer's tokens
		}
	}
	if c.config.Server && !e.listenerClosed && !e.announced[c] {
		return true // the accept queue may take it
	}
	// syncAt's address-token issuance, pending until issued (it retries on
	// ErrSendBuffer).
	return c.config.Server && !c.addressTokenIssued && c.config.AddressTokens != nil && c.addressTokenReady()
}

// verifySyncSkip makes every sync receiveFlow skips run anyway and check it
// changed nothing: syncNeeded copies sync's and syncAt's conditions by hand,
// so an action added to them without a matching condition fails a test
// instead of silently not running. Tests set it (TestMain).
var verifySyncSkip bool

// syncEffects is what the endpoint's sync can change for a connection. Not
// the accept queue's length: Accept pops it on the caller's goroutine, so it
// can change between the reads without the sync; announced records the sync
// queuing the connection.
type syncEffects struct {
	routeSync   routeSyncCache
	resetSynced resetSyncKey
	announced   bool
	tokenIssued bool
	conns       int
	idsVersion  uint64
	err         error
}

func (e *ServerEndpoint) syncEffects(c *Conn) syncEffects {
	return syncEffects{routeSync: c.routeSync, resetSynced: c.resetSynced, announced: e.announced[c], tokenIssued: c.addressTokenIssued, conns: len(e.conns), idsVersion: e.router.idsVersion, err: c.err}
}

func (e *ServerEndpoint) verifySkippedSync(c *Conn, now time.Time) {
	before := e.syncEffects(c)
	err := e.syncAt(c, now)
	if after := e.syncEffects(c); err != nil || after != before {
		panic(fmt.Sprintf("quic: a skipped sync would have acted: %+v -> %+v, err %v", before, after, err))
	}
}
