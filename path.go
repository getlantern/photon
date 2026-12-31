package quic

import (
	"context"
	"errors"
	"net"
	"net/netip"

	"github.com/getlantern/photon/internal/transport"
)

// Path is a client path. AddPath creates an unvalidated migration handle using
// a caller-owned Transport; Close never closes that Transport's socket and cannot
// close the currently active migration path. OpenPath creates a validated
// multipath path with an owned socket; its Close abandons that path and socket.
// Closing the last viable multipath path is rejected. Multipath IDs cannot be reused.
type Path struct {
	migration     *transport.MigrationPath
	server        *transport.UDPServer
	conn          *transport.Conn
	connection    context.Context
	id            uint64
	local, remote netip.AddrPort
}

// PathAbandonedError is the cause of a path's context ending when a failure or
// the peer ended the path. It unwraps to the local failure, if there was one.
type PathAbandonedError = transport.PathAbandonedError

// Context ends when the path is abandoned or the connection ends. Its cause
// (context.Cause) says why: ErrPathClosed if the application closed it, a
// *PathAbandonedError if its network went away, it failed validation or the peer
// abandoned it, or the connection's error. An abandoned path doesn't come back
// by itself: open a new one once its network returns.
//
// A network is known to be gone once sending on it fails. A path that only
// stops getting answers is kept, and used again once it gets them, unless it is
// being validated again, as after its packet size had to shrink. When the
// connection's last path fails, this ends only if the connection does. An AddPath handle moves the primary path, so its
// context is that path's (Conn.PathContext(0)), which Close doesn't end.
func (p *Path) Context() context.Context {
	if ctx, ok := p.conn.PathContext(p.connection, p.id); ok {
		return ctx
	}
	return p.connection
}

func (p *Path) ID() uint64 { return p.id }
func (p *Path) LocalAddr() net.Addr {
	if p.migration != nil {
		local, _ := p.migration.Addresses()
		return net.UDPAddrFromAddrPort(local)
	}
	if p.conn != nil {
		if local, _, ok := p.conn.CurrentPathAddresses(p.id); ok {
			return net.UDPAddrFromAddrPort(local)
		}
	}
	return net.UDPAddrFromAddrPort(p.local)
}
func (p *Path) RemoteAddr() net.Addr {
	if p.migration != nil {
		_, remote := p.migration.Addresses()
		return net.UDPAddrFromAddrPort(remote)
	}
	if p.conn != nil {
		if _, remote, ok := p.conn.CurrentPathAddresses(p.id); ok {
			return net.UDPAddrFromAddrPort(remote)
		}
	}
	return net.UDPAddrFromAddrPort(p.remote)
}

// PathAddresses returns the last bound local and remote addresses for a
// negotiated multipath path. The pair is a consistent snapshot, retained after
// abandonment or shutdown. A found binding does not imply current reachability.
// Path 0 has one from handshake confirmation, about a round trip after a dial.
func (c *Conn) PathAddresses(id uint64) (local, remote net.Addr, ok bool) {
	if c.raw == nil {
		return nil, nil, false
	}
	l, r, ok := c.raw.CurrentPathAddresses(id)
	if !ok {
		return nil, nil, false
	}
	return net.UDPAddrFromAddrPort(l), net.UDPAddrFromAddrPort(r), true
}

// PathContext returns the context of a negotiated multipath path by its ID, as
// Path.Context does, for paths without a Path: the primary path, 0, and a
// server's. It reports false for a path PathAddresses has no addresses for.
func (c *Conn) PathContext(id uint64) (context.Context, bool) {
	if c.raw == nil {
		return nil, false
	}
	return c.raw.PathContext(c.ctx, id)
}

// Migrate moves this path to a new concrete local socket, retaining its path ID.
// Port zero chooses a free port. The address family must remain unchanged:
// only the primary path can move to the other family (Conn.Migrate), because
// that moves to the server's preferred address, which servers accept only there.
// Completion and cancellation follow Conn.Migrate; LocalAddr reports the result.
func (p *Path) Migrate(ctx context.Context, local *net.UDPAddr) error {
	if p.migration != nil {
		return errors.New("quic: use Probe and Switch with an AddPath handle")
	}
	if local == nil || local.Port < 0 || local.Port > 65535 {
		return errors.New("quic: explicit migration address required")
	}
	return p.server.MigratePath(ctx, p.conn, p.id, local.AddrPort())
}

func (p *Path) Close() error {
	if p.migration != nil {
		return p.migration.Close()
	}
	return p.server.CloseCurrentOpenedPath(context.Background(), p.conn, p.id)
}

// OpenPath opens and validates an additional path on a dialed connection.
// Multipath must be negotiated. Each ID is usable once, in increasing
// initiation order. Concurrent calls are ordered by the owner; initiating a
// higher ID abandons skipped lower IDs, which can't be initiated later.
// IDs start at 1–3 and go up to 4,095 over the connection's life (fewer with
// an application ConnectionIDGenerator, whose connection stops issuing
// connection IDs after 4,096).
// A later ID waits, within ctx, until both endpoints allow it: each releases
// an abandoned path three PTOs after both sides abandon it, and raises its
// maximum path ID by one per path released. While it waits for the peer's
// limit or CIDs, the client sends PATHS_BLOCKED or PATH_CIDS_BLOCKED.
// When a path's network goes away, so that sending on it fails, the path is
// abandoned if another can carry on, and its Context ends. To use the network
// again once it returns, open a new path there, with a new ID.
// Both addresses require concrete IPs; local port zero selects a free port.
// The peer must permit active migration to its handshake address.
// The context bounds CID exchange and validation. Cancellation closes the new
// socket, unless the connection has moved to it by itself or another uses it:
// then it closes once nothing does. An ID whose probe was queued remains consumed. The peer can use its
// existing listener address. Servers can validate client NAT address rebinding;
// local socket migration is available through Conn.Migrate and Path.Migrate.
// Conn.Migrate can move the primary path to the other family through the
// server's preferred address there. To move another path to the other family,
// open a path there (local and remote must share a family, so the server needs
// an address in it, such as a preferred address) and abandon the old one.
func (c *Conn) OpenPath(ctx context.Context, id uint64, local, remote *net.UDPAddr) (*Path, error) {
	if local == nil || remote == nil || local.Port < 0 || local.Port > 65535 || remote.Port < 1 || remote.Port > 65535 {
		return nil, errors.New("quic: explicit path addresses required")
	}
	address, err := c.server.OpenPath(ctx, c.raw, id, local.AddrPort(), remote.AddrPort())
	if err != nil {
		return nil, c.connectionError(err)
	}
	return &Path{server: c.server, conn: c.raw, connection: c.ctx, id: id, local: address, remote: remote.AddrPort()}, nil
}

// AbandonPath retires one negotiated path, including primary path ID zero.
// Another validated path must remain. Queued and unacknowledged reliable data
// moves to that path. Repeated abandonment is harmless; IDs cannot be reused.
// This operation keeps UDP sockets open, including shared listener sockets.
// Use Path.Close to release a socket allocated by OpenPath.
func (c *Conn) AbandonPath(ctx context.Context, id uint64) error {
	return c.server.AbandonPath(ctx, c.raw, id)
}

// SetPathBackup asks the peer to use this path as backup (true) or available
// (false). This is a receive preference, not a change to local sending policy.
// It returns after queuing the update, not after peer acknowledgment. The peer
// may apply its own scheduling policy. Repeating the same preference is harmless.
func (c *Conn) SetPathBackup(ctx context.Context, id uint64, backup bool) error {
	return c.server.SetPathBackup(ctx, c.raw, id, backup)
}
