//go:build linux || darwin

package transport

import "golang.org/x/sys/unix"

// raiseSocketBuffers requests socketBufferSize through SO_RCVBUF and
// SO_SNDBUF where a buffer is smaller, leaving a larger one alone, and,
// where the platform has one (Linux's SO_RCVBUFFORCE and SO_SNDBUFFORCE,
// for a process with CAP_NET_ADMIN), retries with the force option if the
// system capped it. It reports whether it could reach the socket.
func raiseSocketBuffers(socket socketController) bool {
	raw, err := socket.SyscallConn()
	if err != nil {
		return false
	}
	return raw.Control(func(fd uintptr) {
		for _, opt := range [][2]int{{unix.SO_RCVBUF, udpRcvBufForce}, {unix.SO_SNDBUF, udpSndBufForce}} {
			short := func() bool {
				size, err := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, opt[0])
				return err == nil && grantedBuffer(size) < socketBufferSize
			}
			if !short() {
				continue
			}
			_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, opt[0], socketBufferSize)
			if opt[1] != 0 && short() {
				_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, opt[1], socketBufferSize)
			}
		}
	}) == nil
}
