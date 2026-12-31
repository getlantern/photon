package transport

import (
	"bytes"
	"errors"
	"net/netip"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

var errPathBinding = errors.New("quic: invalid or missing path address binding")

type pathTuple struct{ local, remote netip.AddrPort }

func canonicalPathTuple(local, remote netip.AddrPort) (pathTuple, error) {
	local, remote = canonicalPeer(local), canonicalPeer(remote)
	if !pathEndValid(local) || !pathEndValid(remote) {
		return pathTuple{}, errPathBinding
	}
	return pathTuple{local, remote}, nil
}

// tupleMemo is canonicalPathTuple's last answer: every datagram of a flow
// asks it, at several layers, for the same addresses.
type tupleMemo struct {
	local, remote netip.AddrPort
	tuple         pathTuple
	err           error
	valid         bool
}

func (m *tupleMemo) canonical(local, remote netip.AddrPort) (pathTuple, error) {
	if m.valid && m.local == local && m.remote == remote {
		return m.tuple, m.err
	}
	tuple, err := canonicalPathTuple(local, remote)
	*m = tupleMemo{local: local, remote: remote, tuple: tuple, err: err, valid: true}
	return tuple, err
}

// pathEndValid rejects, for a canonical address, what no path end can be:
// invalid, port zero, unspecified or multicast. The socket layer also rejects
// limited broadcast as a local end (registeredSocket).
func pathEndValid(a netip.AddrPort) bool {
	return a.IsValid() && a.Port() != 0 && !a.Addr().IsUnspecified() && !a.Addr().IsMulticast()
}

// bindPreparedPath records an already established network context. It neither
// initiates a path nor validates reachability. The owner must enforce client-only
// initiation and authenticate a server's first incoming packet before binding.
// Address changes need a separate migration transaction; this method cannot
// silently overwrite a binding or reset its packet numbers/credit.
func (c *Conn) bindPreparedPath(id uint64, local, remote netip.AddrPort) error {
	if err := c.check(); err != nil {
		return err
	}
	if c.multipath == nil || !c.confirmed {
		return ErrHandshakeUnconfirmed
	}
	tuple, err := canonicalPathTuple(local, remote)
	if err != nil {
		return err
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return errPathBinding
	}
	app := state.application
	if app.network != nil {
		if *app.network != tuple {
			return errPathBinding
		}
		return nil
	}
	if id == 0 && !c.handshakeRemote.IsValid() {
		c.handshakeRemote = tuple.remote
	}
	app.network = &tuple
	c.publishPathAddress(id, tuple)
	return nil
}

// handleBoundMultipathPacket handles an address-aware UDP datagram. A server accepts a first authenticated packet on a CID-prepared,
// unused path. Existing paths require their bound tuple; NAT rebinding needs a
// separate migration transaction. Authenticated replay packets can contribute
// credit, but frames are dispatched only once.
func (c *Conn) handleBoundMultipathPacket(raw []byte, local, remote netip.AddrPort, now time.Time) (result error) {
	return c.handleBoundMultipathPacketECN(raw, local, remote, now, ECNUnknown)
}
func (c *Conn) handleBoundMultipathPacketECN(raw []byte, local, remote netip.AddrPort, now time.Time, marking ECN) (result error) {
	if marking > ECNCE && marking != ECNUnknown {
		return errors.New("quic: invalid ECN codepoint")
	}
	c.recordReceivedDatagram(raw)
	defer c.publishDatagramStatistics()

	// Stateless resets may have an unknown CID or an unparseable header. Test
	// their token only after normal processing fails to authenticate, and only
	// for a known network tuple. Authenticated payload suffixes are never resets.
	// A packet that fails to authenticate changes no path, so the tuple is
	// checked only then, not for every packet.
	before := c.authenticatedPackets
	tuple, tupleErr := c.tuples.canonical(local, remote)
	defer func() {
		if tupleErr == nil && !c.closed && !c.Draining() && c.authenticatedPackets == before && c.resetTupleKnown(tuple, now) && c.isStatelessReset(raw) {
			result = c.beginDraining(ErrStatelessReset, now)
		}
	}()
	if len(raw) == 0 || uint64(len(raw)) > c.config.Parameters.MaxUDPPayloadSize {
		return nil
	}
	if raw[0]&0x80 == 0 {
		return c.handleBoundMultipathData(raw, local, remote, tuple, tupleErr, now, len(raw), marking)
	}
	first, err := c.parseHeader(raw)
	if err != nil {
		return nil
	}
	// Confirmation retires Initial/Handshake processing, including an original
	// compatible version. Their parseable lengths
	// still delimit a trailing 1-RTT packet; never rescan bytes after a bad header.
	for rest := raw; len(rest) > 0; {
		header, err := c.parseHeader(rest)
		if err != nil || header.PacketLen <= 0 || header.PacketLen > len(rest) {
			return nil
		}
		packet := rest[:header.PacketLen]
		rest = rest[header.PacketLen:]
		if !bytes.Equal(header.DCID, first.DCID) {
			continue
		}
		if header.Long {
			continue
		}
		return c.handleBoundMultipathData(packet, local, remote, tuple, tupleErr, now, len(raw), marking)
	}
	return nil
}

// handleBoundMultipathData takes the datagram's tuple as
// handleBoundMultipathPacketECN computed it, with its error.
func (c *Conn) handleBoundMultipathData(raw []byte, local, remote netip.AddrPort, tuple pathTuple, tupleErr error, now time.Time, datagramBytes int, marking ECN) error {
	if c.Closing() {
		return c.receiveClosingMultipath(raw, local, remote, now)
	}
	if err := c.check(); err != nil {
		return err
	}
	if c.multipath == nil || !c.confirmed {
		return ErrHandshakeUnconfirmed
	}
	if tupleErr != nil {
		return nil
	}
	h, err := c.parseHeader(raw)
	if err != nil || h.Long || h.Type != wire.OneRTT {
		return nil
	}
	id, ok := c.multipath.lookupLocal(h.DCID)
	if !ok {
		return nil
	}
	state := c.multipath.path(id)
	accepting := state.application == nil
	if accepting {
		if !c.config.Server || id == 0 || id > c.multipath.peerMax || c.multipath.abandonment(id) != nil || len(state.peer.active[state.peer.current].cid) == 0 || uint64(len(raw)) > c.config.Parameters.MaxUDPPayloadSize {
			return nil
		}
		// CID state and advertised local routing already exist. Allocate only a
		// tentative packet context needed for path-specific key/nonce handling;
		// failed authentication cannot consume the ID or bind an address.
		state.application = newPathApplication(c.multipath.congestionControl)
	} else if state.application.network == nil || *state.application.network != tuple {
		if app := state.application; app.takesLate(tuple, now) && app.localMigrationOn(tuple.local) == nil && c.multipath.abandonment(id) == nil {
			return c.receiveOnLeftTuple(raw, id, now, marking)
		}
		if len(state.application.localMigrations) != 0 && !c.config.Server {
			return c.receiveLocalMigrationCandidate(raw, tuple, now, marking)
		}
		if c.config.allowCandidateMigration {
			return c.receiveMigrationCandidateECN(raw, tuple, now, datagramBytes, marking)
		}
		return nil
	}
	decoded, err := c.decodeMultipathPacketFrom(raw, &h, id, now, marking)
	if err != nil || decoded == nil {
		if accepting {
			state.application = nil
		}
		return err
	}
	// decoded is the connection's receive storage, kept until the next
	// packet: it mustn't hold an oversized STREAM buffer that long.
	defer decoded.releaseStreams()
	app := state.application
	// A tuple the path sends to provisionally isn't validated yet: the CID's
	// record stays with the validated one (migration_provisional.go) until
	// this packet's dispatch commits it.
	provisional := app.migration != nil && app.migration.provisional != nil
	if !provisional {
		state.local.noteReceived(decoded.destinationCID, tuple)
	}
	app.space.notePacketNonProbing(decoded)
	if app.migration != nil {
		if _, err := app.migration.observeAuthenticated(tuple, decoded.number, decoded.nonProbing(), datagramBytes, now, c.migrationPTO(app)); err != nil {
			return err
		}
	}
	if accepting {
		// A copy: taking tuple's address would move it to the heap for
		// every packet, not only the one that accepts a path.
		network := tuple
		app.network = &network
		c.publishPathAddress(id, tuple)
	}
	if err := app.budget.Received(datagramBytes); err != nil {
		return c.fail(err)
	}
	// Observing can expire the candidate the path sends to. Settle after the
	// credit, so a candidate this datagram created isn't credited twice.
	live := *app.budget
	c.settlePeerAddress(id, app, now)
	// Sending moved away from the tuple this packet came in on: its
	// challenges are answered there (RFC 9000 §8.2.2).
	elsewhere := *app.network != tuple
	if elsewhere {
		if r := c.tupleResponder(id, app, tuple, live, now); r != nil {
			for _, frame := range decoded.frames {
				if f, ok := frame.(wire.PathChallengeFrame); ok && r.queueResponse(wire.PathResponseFrame{Data: f.Data}) != nil {
					break
				}
			}
		}
	}
	if err := c.dispatchMultipathPacketFrames(decoded, now, elsewhere); err != nil {
		return err
	}
	// Dispatch can end the path's migration state, as a PATH_ABANDON does.
	if provisional && app.migration != nil && app.migration.provisional == nil && *app.network == tuple {
		state.local.noteReceived(decoded.destinationCID, tuple)
	}
	if accepting && c.multipath.abandonment(id) == nil {
		if err := c.validateMultipathPath(id); err != nil {
			return c.fail(err)
		}
	}
	// The recovery timer is armed from the path's sent packets, its RTT and
	// backoff, and whether it can send (a CID, amplification credit). Sends
	// and ACKs arm it as they change those. A packet of STREAM frames alone
	// (pathPacket.streams) on a validated, settled path changes none of them,
	// and Arm on unchanged inputs computes the deadline it has (it reads now
	// only for the anti-deadlock probe, which a path never arms), so such a
	// packet, nearly every one a bulk receiver gets, skips it.
	if len(decoded.streams) == 0 || accepting || app.migration != nil || !app.budget.Validated() || app.armStale || app.timer.Backoff() != 0 {
		c.armPathRecovery(id, now)
	} else {
		c.settledStreamData = true
		if verifySettledSkip {
			c.verifySkippedArm(id, now)
		}
	}
	return nil
}

// receiveOnLeftTuple handles a packet the server sent before it followed this
// client's move, for the data in it. Two kinds are dropped, as if lost.
// One with a challenge has to be answered from where it came in (RFC 9000
// §8.2.2), an address the client is done with. One that acknowledges what was
// sent since the move took one path out and the other back, so its RTT is
// neither's. To skip only its ACK could lose that for good: a peer needn't
// repeat ranges once the packet that carried them is acknowledged.
func (c *Conn) receiveOnLeftTuple(raw []byte, id uint64, now time.Time, marking ECN) error {
	authenticated, err := c.authenticateMultipathPacketECN(raw, now, marking)
	if err != nil || authenticated == nil {
		return err
	}
	if !c.multipath.path(id).application.takesFrames(id, authenticated.packet.frames) {
		// An answer proves the tuple challenged, wherever it comes in (§8.2.3).
		for _, frame := range authenticated.packet.frames {
			if response, ok := frame.(wire.PathResponseFrame); ok {
				if err := c.receiveMigrationResponse(id, response, now); err != nil {
					return err
				}
				if err := c.handlePathResponseOnPath(id, response, now); err != nil {
					return c.fail(err)
				}
			}
		}
		return nil
	}
	decoded, err := c.recordMultipathPacket(authenticated, now)
	if err != nil || decoded == nil {
		return err
	}
	if err := c.dispatchMultipathPacket(decoded, now); err != nil {
		return err
	}
	c.armPathRecovery(id, now)
	return nil
}

// takesFrames reports whether a packet on path id with these frames counts at a
// tuple the path has left (receiveOnLeftTuple).
func (a *pathApplication) takesFrames(id uint64, frames []wire.Frame) bool {
	for _, frame := range frames {
		var ack wire.AckFrame
		var acked uint64
		switch f := frame.(type) {
		case wire.PathChallengeFrame:
			return false
		case wire.AckFrame:
			ack = f
		case wire.PathAckFrame:
			ack, acked = f.AckFrame, f.PathID
		default:
			continue
		}
		if acked == id && len(ack.Ranges) > 0 && ack.Ranges[0].Largest >= a.movedPN {
			return false
		}
	}
	return true
}

// nextBoundMultipathPacket commits output together with its immutable address
// pair. The UDP owner must send using that local address/socket and destination,
// or terminate on a failed write. Binding all sendable contexts is mandatory so
// selecting an unbound path cannot consume a packet number before failing.
func (c *Conn) nextBoundMultipathPacket(now time.Time) (uint64, pathTuple, []byte, error) {
	if c.pendingWrite != nil && !c.Closing() && !c.Draining() && !c.closed {
		return 0, pathTuple{}, nil, nil
	}

	c.maybeRotatePeerID()
	if c.Closing() {
		s := c.closing
		if s.network == nil {
			return 0, pathTuple{}, nil, errPathBinding
		}
		if s.closeAnswersValidated(now) && (c.packetRoutes == nil || c.packetRoutes.reserve(*s.validated)) {
			tuple := *s.validated
			b, err := c.nextValidatedClose(now)
			return s.pathID, tuple, b, err
		}
		if c.packetRoutes != nil && !c.packetRoutes.reserve(*s.network) {
			return 0, pathTuple{}, nil, nil
		}
		b, err := c.nextClosingDatagram(now)
		return s.pathID, *s.network, b, err
	}
	if err := c.check(); err != nil {
		return 0, pathTuple{}, nil, err
	}
	if c.multipath == nil || !c.confirmed {
		return 0, pathTuple{}, nil, ErrHandshakeUnconfirmed
	}
	// Migration probes below return sealed packets before nextMultipathPacket
	// runs, so check the keys' usage here too.
	if err := c.updateKeysBeforeLimit(now); err != nil {
		return 0, pathTuple{}, nil, c.fail(err)
	}
	if c.probesHeld() && c.migrationProbeDue(now) {
		// A migration's probes keep their synchronous handling: hold the
		// connection until its queued writes settle (the drain barrier).
		return 0, pathTuple{}, nil, nil
	}
	if state, ok := c.multipath.only(); ok {
		// One path: look it up rather than iterate, on every packet.
		if err := c.prepareBoundPath(0, state); err != nil {
			return 0, pathTuple{}, nil, err
		}
		if raw, tuple, err := c.nextBoundProbe(0, state, now); err != nil || raw != nil {
			return 0, tuple, raw, err
		}
	} else {
		for id, state := range c.multipath.all() {
			if err := c.prepareBoundPath(id, state); err != nil {
				return 0, pathTuple{}, nil, err
			}
		}
		for id, state := range c.multipath.all() {
			if raw, tuple, err := c.nextBoundProbe(id, state, now); err != nil || raw != nil {
				return id, tuple, raw, err
			}
		}
	}
	id, raw, err := c.nextMultipathPacket(now)
	if err == nil && raw == nil {
		c.noteMultipathSendIdle()
	}
	if err != nil || raw == nil {
		return id, pathTuple{}, raw, err
	}
	return id, *c.multipath.path(id).application.network, raw, nil
}

// prepareBoundPath clears a path's route block for this send pass and checks
// that a path able to send has its network binding.
func (c *Conn) prepareBoundPath(id uint64, state *pathCIDState) error {
	if state.application != nil {
		state.application.routeBlocked = false
	}
	if c.multipath.abandonment(id) == nil && state.application != nil && len(state.peer.active[state.peer.current].cid) > 0 && state.application.network == nil {
		return errPathBinding
	}
	return nil
}

// nextBoundProbe builds a path's pending migration probe, if it has one,
// before any ordinary packet, and retires stale migration reservations.
func (c *Conn) nextBoundProbe(id uint64, state *pathCIDState, now time.Time) ([]byte, pathTuple, error) {
	if state.application == nil || c.multipath.abandonment(id) != nil {
		return nil, pathTuple{}, nil
	}
	if len(state.application.localMigrations) != 0 {
		raw, tuple, err := c.nextLocalMigrationProbe(id, now)
		if err != nil || raw != nil {
			return raw, tuple, err
		}
	}
	if !c.config.allowCandidateMigration {
		if err := c.retireMigrationReservations(id, nil); err != nil && !errors.Is(err, ErrSendBuffer) {
			return nil, pathTuple{}, err
		}
		return nil, pathTuple{}, nil
	}
	return c.nextMigrationProbe(id, now)
}
