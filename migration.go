package quic

import (
	"context"
	"errors"
	"net"
)

// Migrate moves the primary path of a dialed connection to a new local UDP
// socket, waiting for peer connection IDs and validation. The IP must be
// concrete; port zero selects a free port. The original connection must
// have a concrete LocalAddr and nonzero connection IDs, and the peer must allow
// active migration, unless the migration goes to its preferred address (as a
// cross-family one does, below). Multipath negotiation is not required.
// A local address in the other address family moves the server address too,
// to the server's preferred address in that family, the only other server
// address a client may migrate to (RFC 9000, section 9.6). Without one,
// Migrate returns an error and the path stays where it is. A successful
// cross-family call also ends the automatic preferred-address attempt, which
// then won't start or move the path back; a failed one leaves it as it was.
// Another pending Migrate on this path, or automatic preferred-address
// validation, makes this call return an error without replacing that attempt.
// Staged AddPath candidates can keep probing beside a same-family Migrate or
// the automatic preferred-address migration, and Switch on one of them returns
// an error until that commits or fails. A cross-family Migrate requires the
// path to have no candidates, since its sockets can't reach the new address.
// Cancellation cancels an uncommitted attempt and closes its socket, once
// nothing else that has come to use it meanwhile does. If commit
// wins the race, Migrate returns success. An unused previous socket is closed;
// sockets still backing other paths remain open. The new socket closes once the
// path has left it, or the connection has ended, and nothing else uses it.
func (c *Conn) Migrate(ctx context.Context, local *net.UDPAddr) error {
	if local == nil || local.Port < 0 || local.Port > 65535 {
		return errors.New("quic: explicit migration address required")
	}
	return c.connectionError(c.server.Migrate(ctx, c.raw, local.AddrPort()))
}
