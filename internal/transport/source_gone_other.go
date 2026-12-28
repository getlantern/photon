//go:build darwin

package transport

// sourceGone is for Linux: macOS reports a source address it no longer has as
// EADDRNOTAVAIL.
func sourceGone(err error, _ packetSource) error { return err }
