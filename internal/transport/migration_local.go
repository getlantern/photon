package transport

import (
	"errors"
	"net/netip"
	"slices"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// maxLocalMigrations bounds a path's concurrent staged candidates. Each holds
// a peer CID, a socket and validation timers; four covers probing each of a
// client's interfaces (Wi-Fi, cellular, wired, VPN) at once.
const maxLocalMigrations = 4

func (a *pathApplication) ownsLocalMigration(candidate *migrationCandidate) bool {
	return candidate != nil && slices.Contains(a.localMigrations, candidate)
}

// heldMigration returns the automatic migration that holds this path's ordinary
// output. Staged and preferred-address candidates leave it sendable.
func (a *pathApplication) heldMigration() *migrationCandidate {
	for _, c := range a.localMigrations {
		if !c.preferred && !c.explicitSwitch {
			return c
		}
	}
	return nil
}

// pendingMigrate returns the path's automatic or preferred-address candidate:
// the one that commits on its own once validated. A path has at most one.
func (a *pathApplication) pendingMigrate() *migrationCandidate {
	for _, c := range a.localMigrations {
		if !c.explicitSwitch {
			return c
		}
	}
	return nil
}

// migratingTo reports whether a local candidate probes remote.
func (a *pathApplication) migratingTo(remote netip.AddrPort) bool {
	for _, c := range a.localMigrations {
		if c.tuple.remote == remote {
			return true
		}
	}
	return false
}

// reachable reports whether a staged candidate's socket can probe remote.
func reachable(local, remote netip.AddrPort) bool {
	return local.Addr().Is4() == canonicalPeer(remote).Addr().Is4()
}

// stagedReach reports whether every staged candidate could move to remote.
func (a *pathApplication) stagedReach(remote netip.AddrPort) bool {
	for _, c := range a.localMigrations {
		if c.explicitSwitch && !reachable(c.tuple.local, remote) {
			return false
		}
	}
	return true
}

func (a *pathApplication) localMigrationOn(local netip.AddrPort) *migrationCandidate {
	for _, c := range a.localMigrations {
		if c.tuple.local == local {
			return c
		}
	}
	return nil
}

func (a *pathApplication) removeLocalMigration(candidate *migrationCandidate) {
	a.localMigrations = slices.DeleteFunc(a.localMigrations, func(c *migrationCandidate) bool { return c == candidate })
	if len(a.localMigrations) == 0 {
		a.localMigrations = nil
	}
}

// prepareLocalMigration reserves a new local tuple and a fresh destination CID.
// The socket owner must first register the concrete local address. This operation
// sends no packet, moves no binding, and changes no shared packet/recovery state.
func (c *Conn) prepareLocalMigration(id uint64, local netip.AddrPort, now time.Time) (*migrationCandidate, error) {
	return c.prepareClientMigration(id, local, netip.AddrPort{}, false, false, now)
}

// prepareLocalPathProbe reserves a candidate for separate validation and switching.
// Only probing frames may be sent on it until the caller commits it explicitly.
// The established path remains eligible for ordinary application traffic.
func (c *Conn) prepareLocalPathProbe(id uint64, local netip.AddrPort, now time.Time) (*migrationCandidate, error) {
	return c.prepareClientMigration(id, local, netip.AddrPort{}, false, true, now)
}

// preparePreferredMigration authorizes only a destination advertised in this
// connection's authenticated transport parameters. Socket selection stays with
// the owner; this operation does not send or switch the established binding.
func (c *Conn) preparePreferredMigration(local, remote netip.AddrPort, now time.Time) (*migrationCandidate, error) {
	return c.prepareClientMigration(0, local, remote, true, false, now)
}

var (
	errFamilyNoPreferred = errors.New("quic: the server has no preferred address in the new address family")
	errFamilyPath        = errors.New("quic: only the primary path can migrate to the other address family; open a path there instead")
)

// crossFamilyRemote returns the server address that migrating path id to
// local's address family targets, when that family differs from the path's.
// The server's address changes with the family, and a client may migrate only
// to the server's preferred address (RFC 9000, section 9.6), which servers
// accept only on the primary path.
func (c *Conn) crossFamilyRemote(id uint64, local netip.AddrPort) (netip.AddrPort, bool, error) {
	app := c.multipath.path(id).application
	v4 := local.Addr().Unmap().Is4()
	if v4 == app.network.remote.Addr().Is4() {
		return netip.AddrPort{}, false, nil
	}
	if id != 0 {
		return netip.AddrPort{}, false, errFamilyPath
	}
	if c.peerParams != nil && c.peerParams.PreferredAddress != nil {
		p := c.peerParams.PreferredAddress
		remote := netip.AddrPortFrom(netip.AddrFrom16(p.IPv6), p.IPv6Port)
		if v4 {
			remote = netip.AddrPortFrom(netip.AddrFrom4(p.IPv4), p.IPv4Port)
		}
		if matchesPreferredAddress(p, remote) {
			return remote, true, nil
		}
	}
	return netip.AddrPort{}, false, errFamilyNoPreferred
}

func (c *Conn) preferredDestination(remote netip.AddrPort) bool {
	if c.peerParams == nil {
		return false
	}
	return matchesPreferredAddress(c.peerParams.PreferredAddress, remote)
}

func matchesPreferredAddress(p *wire.PreferredAddress, remote netip.AddrPort) bool {
	if p == nil || !remote.IsValid() {
		return false
	}
	remote = canonicalPeer(remote)
	v4 := netip.AddrFrom4(p.IPv4)
	v6 := netip.AddrFrom16(p.IPv6)
	return (p.IPv4Port != 0 && !v4.IsUnspecified() && remote == netip.AddrPortFrom(v4, p.IPv4Port)) ||
		(p.IPv6Port != 0 && !v6.IsUnspecified() && remote == netip.AddrPortFrom(v6, p.IPv6Port))
}

// Candidates share a path on distinct local sockets, up to maxLocalMigrations.
// Staged (explicit) candidates and at most one automatic or preferred one can
// coexist. An automatic one holds the path's ordinary output, which staged
// probes don't use, and its commit leaves their peer address in place. A
// preferred one changes the peer address on commit, and the staged candidates
// move with it and validate again, so each must be in the new address's family.
func (c *Conn) prepareClientMigration(id uint64, local, remote netip.AddrPort, preferred, explicit bool, now time.Time) (*migrationCandidate, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	if c.config.Server || !c.confirmed || c.peerParams == nil || c.multipath == nil {
		return nil, errPathInitiation
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil || c.multipath.abandonment(id) != nil {
		return nil, errPathInitiation
	}
	app := state.application
	if app.network == nil || (app.migration != nil && app.migration.candidate != nil) || (id != 0 && app.validation.state != PathValidated) {
		return nil, errPathInitiation
	}
	if len(app.localMigrations) >= maxLocalMigrations {
		return nil, errPathInitiation
	}
	for _, other := range app.localMigrations {
		// At most one automatic or preferred candidate; staged ones on a
		// preferred commit move to its address, so they must reach it.
		if (!explicit && !other.explicitSwitch) || (preferred && !reachable(other.tuple.local, remote)) {
			return nil, errPathInitiation
		}
	}
	if preferred {
		if id != 0 || !c.preferredDestination(remote) {
			return nil, errPathInitiation
		}
	} else {
		remote = app.network.remote
	}
	tuple, err := canonicalPathTuple(local, remote)
	if err != nil {
		return nil, err
	}
	if tuple == *app.network || (!preferred && tuple.local == app.network.local) || tuple.local.Addr().Is4() != tuple.remote.Addr().Is4() || app.localMigrationOn(tuple.local) != nil {
		return nil, errPathBinding
	}
	// A staged candidate moves with a pending preferred migration, so it must
	// be able to reach that address too.
	if pending := app.pendingMigrate(); explicit && pending != nil && pending.preferred && !reachable(tuple.local, pending.tuple.remote) {
		return nil, errPathInitiation
	}
	// disable_active_migration bars a new local address toward the handshake
	// address, unless the client has acted on preferred_address (RFC 9000,
	// section 9). A path on another server address has: that address can
	// only be a preferred one. A server may advertise its handshake address
	// as the preferred address in that family, to return to after the move.
	acted := preferred && c.handshakeRemote.IsValid() && app.network.remote != c.handshakeRemote
	if !acted && tuple.local != app.network.local && c.peerParams.DisableActiveMigration && (!c.handshakeRemote.IsValid() || tuple.remote == c.handshakeRemote) {
		return nil, errPathInitiation
	}
	candidate, err := newUncreditedMigrationCandidate(tuple, now, c.migrationPTO(app))
	if err != nil {
		return nil, err
	}
	candidate.freshCID = true
	candidate.preferred = preferred
	candidate.explicitSwitch = explicit
	candidate.sparePreferredID = !preferred && id == 0 && c.peerParams.PreferredAddress != nil && !c.preferredAttempted
	candidate.peerSequence, candidate.hasPeerSequence = state.peer.reserveMigrationID(candidate)
	if !candidate.hasPeerSequence {
		return nil, errPathCIDCapacity
	}
	// Clients are not subject to the server's anti-amplification limit. Reachability
	// validation is still pending and must not be inferred from this budget flag.
	candidate.budget.Validate()
	app.localMigrations = append(app.localMigrations, candidate)
	return candidate, nil
}

// cancelLocalMigration commits cancellation only with any required reliable CID
// retirement. On queue pressure the pending operation remains available to retry.
func (c *Conn) cancelLocalMigration(id uint64, candidate *migrationCandidate) error {
	if err := c.check(); err != nil {
		return err
	}
	if c.multipath == nil {
		return errPathInitiation
	}
	state := c.multipath.path(id)
	if state == nil || state.application == nil || !state.application.ownsLocalMigration(candidate) {
		return errMigrationState
	}
	app := state.application
	at := slices.Index(app.localMigrations, candidate)
	app.removeLocalMigration(candidate)
	var keep *migrationCandidate
	if app.migration != nil {
		keep = app.migration.candidate
	}
	if err := c.retireMigrationReservations(id, keep); err != nil {
		app.localMigrations = slices.Insert(app.localMigrations, at, candidate)
		return err
	}
	return nil
}
