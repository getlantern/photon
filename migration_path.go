package quic

import (
	"context"
	"errors"

	"github.com/getlantern/photon/internal/transport"
)

// ErrPathClosed reports that a migration handle or its socket owner is closed.
// It is also why a path's context ended if the application closed the path.
var ErrPathClosed = transport.ErrPathClosed

// ErrPathNotValidated reports an attempt to switch before Probe succeeds.
var ErrPathNotValidated = transport.ErrPathNotValidated

// ErrWildcardPathAddress reports an AddPath Transport bound to a wildcard
// address: AddPath needs the concrete address of the network to probe.
var ErrWildcardPathAddress = errors.New("quic: AddPath needs a Transport bound to a concrete address, not a wildcard")

// AddPath associates a Transport with this client's primary path without probing
// or switching. The Transport must have a concrete address of the current peer's
// address family, and the connection must already have a concrete local binding.
// Right after a dial it waits for handshake confirmation, about a round trip. On
// an early (0-RTT) connection, wait for HandshakeComplete first: until then it
// returns an error.
//
// A wildcard socket (0.0.0.0 or [::]) is refused with ErrWildcardPathAddress,
// unlike quic-go, which takes one: photon names a handle's local address before
// it probes, and a wildcard socket's address depends on the route, or on the
// network it is bound to (Android's Network.bindSocket, SO_BINDTODEVICE,
// IP_BOUND_IF), which photon can't learn reliably. To probe a particular
// network, bind the Transport's socket to that network's own IP address: the
// interface address of the Wi-Fi or cellular network to use.
//
// Probe validates reachability; Switch later selects the socket.
// The Transport retains ownership of its socket. Several handles can probe at
// once, and Switch can select any validated one, including after another switch.
// Each pending probe holds one of the peer's spare connection IDs (three with the
// default limit); a Probe beyond that waits for one to free up. When the
// connection moves to the server's preferred address, handles move with it:
// RemoteAddr reports the new address, and a handle validates again there.
// Until it has, Switch returns ErrPathNotValidated and Probe waits.
func (c *Conn) AddPath(t *Transport) (*Path, error) {
	if c == nil || c.server == nil || c.raw == nil || t == nil {
		return nil, errors.New("quic: connection and Transport are required")
	}
	source, err := t.init(1024)
	if err != nil {
		return nil, err
	}
	// The address as the runtime parsed it, after its validation of the
	// socket, whatever net.Addr form the socket reports.
	if source.PrimaryAddress().Addr().IsUnspecified() {
		return nil, ErrWildcardPathAddress
	}
	migration, err := c.server.AddMigrationPath(context.Background(), c.raw, source)
	if err != nil {
		return nil, c.connectionError(err)
	}
	local, remote := migration.Addresses()
	return &Path{server: c.server, conn: c.raw, connection: c.ctx, migration: migration, local: local, remote: remote}, nil
}

// Probe validates an AddPath migration handle without switching ordinary traffic.
// Like quic-go's, it keeps probing until validation succeeds or ctx ends: each
// round of up to three challenges waits twice as long as the last, from the
// PTO to at most 30 seconds, on one of the peer's connection IDs. A candidate
// the connection loses, its connection ID revoked, is replaced, and a Probe
// that finds no spare connection ID or candidate slot waits for one. It
// returns nil; context.Cause(ctx) once ctx ends; ErrPathClosed once the handle
// or its socket is closed; the connection's error once the connection is
// closed; or the write error that failed the handle's socket.
// Concurrent calls on one handle serialize with context cancellation. Successful
// validation is reusable; canceling an unfinished probe releases its candidate.
// OpenPath performs validation itself and does not use this migration operation.
func (p *Path) Probe(ctx context.Context) error {
	if p.migration == nil {
		return errors.New("quic: Probe requires an AddPath migration handle")
	}
	return p.migration.Probe(ctx)
}

// Switch selects a successfully probed AddPath handle for primary-path traffic.
// It waits for an outstanding write to finish before committing the new binding,
// and returns an error while a Conn.Migrate on the path is still pending. A
// socket that Conn.Migrate opened and the path leaves here is closed, unless
// something else uses it or only additional paths' sockets would remain.
//
// Keep the Transport in use open until Switch, or a Conn.Migrate away from it,
// returns. If an additional path works, the primary path ends with its
// Transport, and nothing can move it any more.
func (p *Path) Switch() error {
	if p.migration == nil {
		return errors.New("quic: Switch requires an AddPath migration handle")
	}
	return p.migration.Switch()
}
