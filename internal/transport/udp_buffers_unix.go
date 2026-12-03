//go:build linux || darwin

package transport

import "golang.org/x/sys/unix"

// raiseSocketBuffers raises SO_RCVBUF and SO_SNDBUF to socketBufferSize
// where a buffer is smaller, and never lowers one. Where the platform has a
// force option (Linux's SO_RCVBUFFORCE and SO_SNDBUFFORCE, for a process
// with CAP_NET_ADMIN), that's tried first. A plain request follows only
// where it can't leave the buffer smaller than it was: the kernel caps a
// plain request at the system maximum, so a buffer forced above that
// maximum would otherwise shrink. It reports whether it could reach the
// socket.
func raiseSocketBuffers(socket socketController) bool {
	return raiseSocketBuffersWith(socket, systemBufferMaximum)
}

// raiseSocketBuffersWith is raiseSocketBuffers with the system maximum's
// source. Where the maximum can't be read, as in a container whose network
// namespace hides it, the plain request is made anyway and checked: if it
// lowered the buffer, the earlier size is asked for again. That restores
// any buffer up to the maximum; one already above it, which only a
// privileged process can set, stays capped, but a privileged process's own
// force request succeeds before this point.
func raiseSocketBuffersWith(socket socketController, maximum func(opt int) (int, bool)) bool {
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
			max, known := maximum(opt[0])
			if known && before > max {
				continue
			}
			_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, opt[0], socketBufferSize)
			if after, ok := size(); !known && ok && after < before {
				_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, opt[0], before)
			}
		}
	}) == nil
}
