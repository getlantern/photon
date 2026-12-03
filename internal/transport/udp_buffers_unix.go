//go:build linux || darwin

package transport

import "golang.org/x/sys/unix"

// raiseSocketBuffers raises SO_RCVBUF and SO_SNDBUF to socketBufferSize
// where a buffer is smaller, and never lowers one. Where the platform has a
// force option (Linux's SO_RCVBUFFORCE and SO_SNDBUFFORCE, for a process
// with CAP_NET_ADMIN), that's tried first. A plain request follows only
// where it can't leave the buffer smaller than it was: the kernel caps a
// plain request at the system maximum, so a buffer forced above that
// maximum would otherwise shrink (plainRequestSafe). It reports whether it
// could reach the socket.
func raiseSocketBuffers(socket socketController) bool {
	return raiseSocketBuffersWith(socket, plainRequestSafe)
}

// raiseSocketBuffersWith is raiseSocketBuffers with the check that a plain
// request can't lower a buffer of size before.
func raiseSocketBuffersWith(socket socketController, safe func(opt, before int) bool) bool {
	raw, err := socket.SyscallConn()
	if err != nil {
		return false
	}
	return raw.Control(func(fd uintptr) {
		for _, opt := range [][2]int{{unix.SO_RCVBUF, udpRcvBufForce}, {unix.SO_SNDBUF, udpSndBufForce}} {
			size := func() (int, bool) {
				reported, err := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, opt[0])
				return grantedBuffer(reported), err == nil
			}
			before, ok := size()
			if !ok || before >= socketBufferSize {
				continue
			}
			if opt[1] != 0 && unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, opt[1], socketBufferSize) == nil {
				continue
			}
			if safe(opt[0], before) {
				_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, opt[0], socketBufferSize)
			}
		}
	}) == nil
}
