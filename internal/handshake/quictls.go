package handshake

import (
	"context"
	"crypto/tls"
)

// QUICTLS is the TLS 1.3 machinery a connection drives: the methods of
// crypto/tls's QUICConn that TLS uses, over photon's own event and session
// types. crypto/tls implements it by default (stdQUICTLS); another stack, such
// as one that emits an arbitrary ClientHello, can implement it instead.
type QUICTLS interface {
	Start(ctx context.Context) error
	HandleData(level tls.QUICEncryptionLevel, data []byte) error
	NextEvent() QUICEvent
	SetTransportParameters(params []byte)
	SendSessionTicket(earlyData bool, extra [][]byte) error
	StoreSession(session QUICSession) error
	ConnectionState() tls.ConnectionState
	Close() error
}

// QUICEvent is one TLS event. Kind and Level use crypto/tls's constants, which
// any implementation maps its own onto.
type QUICEvent struct {
	Kind  tls.QUICEventKind
	Level tls.QUICEncryptionLevel
	Data  []byte
	Suite uint16
	// Session is set for QUICResumeSession and QUICStoreSession. Changes made
	// through it are seen by the TLS stack, as crypto/tls's SessionState is.
	Session QUICSession
	Err     error
}

// QUICSession is the part of a TLS session state that TLS reads and edits.
type QUICSession interface {
	Extra() [][]byte
	SetExtra([][]byte)
	EarlyData() bool
	SetEarlyData(bool)
}

// newQUICTLS builds the QUICTLS for a connection. Tests replace it.
var newQUICTLS = func(server bool, config *tls.QUICConfig) QUICTLS {
	if server {
		return stdQUICTLS{tls.QUICServer(config)}
	}
	return stdQUICTLS{tls.QUICClient(config)}
}

type stdQUICTLS struct{ conn *tls.QUICConn }

func (s stdQUICTLS) Start(ctx context.Context) error { return s.conn.Start(ctx) }
func (s stdQUICTLS) HandleData(level tls.QUICEncryptionLevel, data []byte) error {
	return s.conn.HandleData(level, data)
}
func (s stdQUICTLS) SetTransportParameters(params []byte) { s.conn.SetTransportParameters(params) }
func (s stdQUICTLS) SendSessionTicket(earlyData bool, extra [][]byte) error {
	return s.conn.SendSessionTicket(tls.QUICSessionTicketOptions{EarlyData: earlyData, Extra: extra})
}
func (s stdQUICTLS) StoreSession(session QUICSession) error {
	return s.conn.StoreSession(session.(stdSession).SessionState)
}
func (s stdQUICTLS) ConnectionState() tls.ConnectionState { return s.conn.ConnectionState() }
func (s stdQUICTLS) Close() error                         { return s.conn.Close() }

func (s stdQUICTLS) NextEvent() QUICEvent {
	e := s.conn.NextEvent()
	out := QUICEvent{Kind: e.Kind, Level: e.Level, Data: e.Data, Suite: e.Suite, Err: e.Err}
	if e.SessionState != nil {
		out.Session = stdSession{e.SessionState}
	}
	return out
}

type stdSession struct{ *tls.SessionState }

func (s stdSession) Extra() [][]byte      { return s.SessionState.Extra }
func (s stdSession) SetExtra(x [][]byte)  { s.SessionState.Extra = x }
func (s stdSession) EarlyData() bool      { return s.SessionState.EarlyData }
func (s stdSession) SetEarlyData(on bool) { s.SessionState.EarlyData = on }
