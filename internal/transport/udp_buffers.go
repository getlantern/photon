package transport

// socketBufferSize is the receive and send buffer each UDP socket asks for,
// as quic-go does. The kernel's default receive buffer (about 208 KB on
// Linux) holds under a millisecond of a bulk transfer, so a reader that
// stalls longer, for a collection or a scheduling delay, loses datagrams
// on a path that drops nothing; each loss then costs a retransmission and a
// congestion response.
const socketBufferSize = 7 << 20

// configureSocketBuffers asks for socketBufferSize in both directions,
// forcing it where the platform allows a privileged process to exceed the
// system's cap. Failures are ignored: larger buffers help, but aren't
// required.
func configureSocketBuffers(socket any) {
	if c, ok := socket.(interface{ SetReadBuffer(int) error }); ok {
		_ = c.SetReadBuffer(socketBufferSize)
	}
	if c, ok := socket.(interface{ SetWriteBuffer(int) error }); ok {
		_ = c.SetWriteBuffer(socketBufferSize)
	}
	if c, ok := socket.(socketController); ok {
		forceSocketBuffers(c)
	}
}
