//go:build !linux

package transport

import (
	"errors"
	"net"
	"net/netip"
)

// batchReader is Linux-only (udp_batch_linux.go); elsewhere a reader reads
// one datagram at a time.
type batchReader struct{}

var errBatchUnsupported = errors.New("quic: recvmmsg unsupported")

func newBatchReader(*net.UDPConn) *batchReader { return nil }

func (*batchReader) read() (*readBuffer, int, []byte, int, netip.AddrPort, error) {
	return nil, 0, nil, 0, netip.AddrPort{}, errBatchUnsupported
}

func (*batchReader) release() {}

func (*batchReader) enableGRO() {}

func (*batchReader) merges() bool { return false }

func (*batchReader) oversized() []byte { return nil }

func (*batchReader) pending() bool { return false }
