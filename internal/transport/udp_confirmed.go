package transport

import "context"

// waitConfirmed waits until c, whose handshake has completed, is confirmed: a
// client may not probe or migrate a path before (RFC 9001, section 4.1.2, and
// RFC 9000, section 9), and Dial returns a round trip earlier. It doesn't wait
// for completion: an early connection's path calls still fail until then.
// It waits unkeyed, since WaitConn would touch c before the ownership check.
func (s *UDPServer) waitConfirmed(ctx context.Context, c *Conn) error {
	owned := false
	return s.Wait(ctx, func(e *ServerEndpoint) (bool, error) {
		if _, ok := e.router.entries[c]; !ok || e.networks[c] == nil {
			if !owned {
				return true, errConnectionOwner
			}
			// It ended while this waited: report why, not that it's gone.
			if err := c.check(); err != nil {
				return true, err
			}
			return true, ErrEndpointClosed
		}
		owned = true
		if err := c.check(); err != nil {
			return true, err
		}
		return !c.complete || c.confirmed, nil
	})
}
