package interop

import (
	"crypto/tls"
	"net"
	"sync"
	"testing"

	quic "github.com/getlantern/photon"
)

// retryTransport listens at address on a Transport that sends Retry to every
// unvalidated address, as ListenAddr did before it matched quic-go. stop
// closes the listener, the Transport and the socket, releasing the address;
// it also runs at cleanup.
func retryTransport(tb testing.TB, address string) (*quic.Transport, func()) {
	tb.Helper()
	udpAddr, err := net.ResolveUDPAddr("udp", address)
	if err != nil {
		tb.Fatal(err)
	}
	socket, err := net.ListenUDP("udp", udpAddr)
	if err != nil {
		tb.Fatal(err)
	}
	tr := &quic.Transport{Conn: socket, VerifySourceAddress: func(net.Addr) bool { return true }}
	stop := sync.OnceFunc(func() { tr.Close(); socket.Close() })
	tb.Cleanup(stop)
	return tr, stop
}

func listenRetry(tb testing.TB, address string, tlsConf *tls.Config, conf *quic.Config) (*quic.Listener, func(), error) {
	tb.Helper()
	tr, stop := retryTransport(tb, address)
	l, err := tr.Listen(tlsConf, conf)
	return l, stop, err
}

func listenEarlyRetry(tb testing.TB, address string, tlsConf *tls.Config, conf *quic.Config) (*quic.EarlyListener, func(), error) {
	tb.Helper()
	tr, stop := retryTransport(tb, address)
	l, err := tr.ListenEarly(tlsConf, conf)
	return l, stop, err
}
