package transport

// outlasts reports whether c goes on after a write failed with cause, when no
// other path can take over: its network is gone, as when a phone leaves Wi-Fi
// before its cellular address appears. The packet then counts as sent and
// lost, like one dropped further along. A network that returns, or a move to
// another, resumes the connection, and the idle timeout ends it otherwise.
//
// Before the handshake is confirmed there is little to keep, and a dial with
// no network should fail at once.
func (c *Conn) outlasts(cause error) bool {
	return networkGone(cause) && c.confirmed && !c.closed && c.err == nil && !c.Closing() && !c.Draining()
}
