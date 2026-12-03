package transport

// socketBufferSize is the receive and send buffer each UDP socket asks for,
// as quic-go does. The kernel's default receive buffer (about 208 KB on
// Linux) holds under a millisecond of a bulk transfer, so a reader that
// stalls longer, for a collection or a scheduling delay, loses datagrams
// on a path that drops nothing; each loss then costs a retransmission and a
// congestion response.
const socketBufferSize = 7 << 20

// configureSocketBuffers raises both of a socket's buffers to
// socketBufferSize, never lowering one: a caller may have set it larger.
// Where the platform can read the size (raiseSocketBuffers), it requests
// only a buffer that's smaller, through the socket options, forcing it on
// Linux where a privileged process may exceed the system's cap. Elsewhere,
// or for a socket without a SyscallConn, it uses the socket's
// SetReadBuffer and SetWriteBuffer. Failures are ignored: larger buffers
// help, but aren't required.
func configureSocketBuffers(socket any) {
	if c, ok := socket.(socketController); ok && raiseSocketBuffers(c) {
		return
	}
	if c, ok := socket.(interface{ SetReadBuffer(int) error }); ok {
		_ = c.SetReadBuffer(socketBufferSize)
	}
	if c, ok := socket.(interface{ SetWriteBuffer(int) error }); ok {
		_ = c.SetWriteBuffer(socketBufferSize)
	}
}
