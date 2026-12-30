package transport

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// Why a path ended, however it did, whether its context was asked for before
// or after, and even if the connection has since ended too.
func TestPathContextCause(t *testing.T) {
	down := errors.New("network down")
	now := time.Unix(100, 0)
	for _, test := range []struct {
		name string
		end  func(c, peer *Conn) error
		want PathAbandonedError
		app  bool
	}{
		{name: "application", end: func(c, _ *Conn) error { return c.abandonRequestedPath(1) }, app: true},
		{name: "network", end: func(c, _ *Conn) error {
			if !c.abandonFailedPaths([]uint64{1}, down) {
				return errors.New("no path left")
			}
			return nil
		}, want: PathAbandonedError{ErrorCode: wire.PathAbandonUnstable, Err: down}},
		{name: "validation", end: func(c, _ *Conn) error { return c.abandonFailedPath(1) }, want: PathAbandonedError{ErrorCode: wire.PathAbandonUnstable, Err: errPathValidationFailed}},
		{name: "peer", end: func(c, peer *Conn) error {
			if err := peer.queueFrameOnPath(0, wire.PathAbandonFrame{PathID: 1, ErrorCode: wire.PathAbandonResourceLimit}); err != nil {
				return err
			}
			packet, err := peer.nextPacketOnPath(0, now)
			if err != nil || packet == nil {
				return errors.Join(err, errors.New("no packet"))
			}
			return c.handleMultipathPacket(packet, now)
		}, want: PathAbandonedError{Remote: true, ErrorCode: wire.PathAbandonResourceLimit}},
	} {
		for _, before := range []bool{true, false} {
			c, peer := sendingPathPair(t, wire.Version1)
			for id := range uint64(2) {
				if err := c.bindPreparedPath(id, netip.AddrPortFrom(netip.MustParseAddr("192.0.2.1"), 443+uint16(id)), netip.MustParseAddrPort("192.0.2.2:443")); err != nil {
					t.Fatal(err)
				}
			}
			connection, closeConnection := context.WithCancelCause(context.Background())
			var asked context.Context
			if before {
				asked, _ = c.PathContext(connection, 1)
				if asked.Err() != nil {
					t.Fatal(test.name, "ended early")
				}
			}
			if err := test.end(c, peer); err != nil {
				t.Fatal(test.name, err)
			}
			if before && asked.Err() == nil {
				t.Fatal(test.name, "still open")
			}
			c.endPath(1, errors.New("a later reason"))
			closeConnection(errors.New("connection closed"))
			ctx, ok := c.PathContext(connection, 1)
			if !ok || before && ctx != asked {
				t.Fatal(test.name, "another context", ok)
			}
			cause := context.Cause(ctx)
			var abandoned *PathAbandonedError
			if test.app {
				if cause != ErrPathClosed {
					t.Fatal(test.name, before, cause)
				}
			} else if !errors.As(cause, &abandoned) || *abandoned != test.want || !errors.Is(cause, test.want.Err) && test.want.Err != nil {
				t.Fatal(test.name, before, cause)
			}
			// The other path lasts as long as the connection.
			if ctx, ok := c.PathContext(connection, 0); !ok || context.Cause(ctx).Error() != "connection closed" {
				t.Fatal(test.name, "path 0:", context.Cause(ctx))
			}
			if _, ok := c.PathContext(connection, 2); ok {
				t.Fatal("a context for a path never opened")
			}
		}
	}
}
