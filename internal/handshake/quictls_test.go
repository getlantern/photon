package handshake

import (
	"context"
	"crypto/tls"
	"sync"
	"testing"
)

// recordingQUICTLS forwards to crypto/tls through the seam alone, recording the
// methods called and the events seen.
type recordingQUICTLS struct {
	inner QUICTLS
	rec   *quicTLSRecord
}

type quicTLSRecord struct {
	mu      sync.Mutex
	methods map[string]int
	events  map[tls.QUICEventKind]int
}

func (r *quicTLSRecord) call(m string) { r.mu.Lock(); r.methods[m]++; r.mu.Unlock() }

func (q recordingQUICTLS) Start(ctx context.Context) error {
	q.rec.call("Start")
	return q.inner.Start(ctx)
}
func (q recordingQUICTLS) HandleData(l tls.QUICEncryptionLevel, b []byte) error {
	q.rec.call("HandleData")
	return q.inner.HandleData(l, b)
}
func (q recordingQUICTLS) NextEvent() QUICEvent {
	e := q.inner.NextEvent()
	q.rec.mu.Lock()
	q.rec.events[e.Kind]++
	q.rec.mu.Unlock()
	return e
}
func (q recordingQUICTLS) SetTransportParameters(p []byte) {
	q.rec.call("SetTransportParameters")
	q.inner.SetTransportParameters(p)
}
func (q recordingQUICTLS) SendSessionTicket(early bool, extra [][]byte) error {
	q.rec.call("SendSessionTicket")
	return q.inner.SendSessionTicket(early, extra)
}
func (q recordingQUICTLS) StoreSession(s QUICSession) error {
	q.rec.call("StoreSession")
	return q.inner.StoreSession(s)
}
func (q recordingQUICTLS) ConnectionState() tls.ConnectionState {
	q.rec.call("ConnectionState")
	return q.inner.ConnectionState()
}
func (q recordingQUICTLS) Close() error { q.rec.call("Close"); return q.inner.Close() }

// Every handshake, resumption and early-data path TLS takes runs through
// QUICTLS: with crypto/tls reached only through the seam, the handshake, key
// and early-data tests pass unchanged, and every method and session event
// crosses it.
func TestQUICTLSSeamCarriesHandshakes(t *testing.T) {
	rec := &quicTLSRecord{methods: map[string]int{}, events: map[tls.QUICEventKind]int{}}
	std := newQUICTLS
	newQUICTLS = func(server bool, config *tls.QUICConfig) QUICTLS {
		return recordingQUICTLS{inner: std(server, config), rec: rec}
	}
	defer func() { newQUICTLS = std }()
	t.Run("handshake", TestProtectedTLSHandshake)
	t.Run("early data", TestTLSEarlyDataPolicy)
	for _, m := range []string{"Start", "HandleData", "SetTransportParameters", "SendSessionTicket", "StoreSession", "ConnectionState", "Close"} {
		if rec.methods[m] == 0 {
			t.Errorf("%s never crossed the seam", m)
		}
	}
	for _, k := range []tls.QUICEventKind{tls.QUICSetReadSecret, tls.QUICSetWriteSecret, tls.QUICWriteData, tls.QUICTransportParameters, tls.QUICHandshakeDone, tls.QUICResumeSession, tls.QUICStoreSession} {
		if rec.events[k] == 0 {
			t.Errorf("event %v never crossed the seam", k)
		}
	}
}
