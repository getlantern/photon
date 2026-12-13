package quic

import "github.com/getlantern/photon/internal/connid"

// ConnectionID identifies a QUIC connection. Values are comparable and can be
// used as map keys. The zero value is invalid: it has no bytes, but differs from
// the zero-length ID that ConnectionIDFromBytes(nil) returns.
type ConnectionID = connid.ConnectionID

// ConnectionIDFromBytes copies b into an immutable connection ID. It panics if
// b is longer than 20 bytes, the maximum supported by QUIC versions 1 and 2.
func ConnectionIDFromBytes(b []byte) ConnectionID { return connid.FromBytes(b) }

// ConnectionIDGenerator supplies unique, unlinkable local connection IDs.
// ConnectionIDLen must be constant and between 0 and 20. Zero-length IDs require
// address-based routing and cannot support migration or multiplexing connections
// to the same peer address. Generator methods must not reenter their Transport.
type ConnectionIDGenerator interface {
	GenerateConnectionID() (ConnectionID, error)
	ConnectionIDLen() int
}
