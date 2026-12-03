package transport

import "golang.org/x/sys/unix"

// forceSocketBuffers retries with SO_RCVBUFFORCE and SO_SNDBUFFORCE where
// the kernel capped the request at net.core.rmem_max or wmem_max, which
// succeeds for a process with CAP_NET_ADMIN. Linux reports twice the size
// set, for its bookkeeping, so half of it is compared.
func forceSocketBuffers(socket socketController) {
	raw, err := socket.SyscallConn()
	if err != nil {
		return
	}
	_ = raw.Control(func(fd uintptr) {
		for _, opt := range [][2]int{{unix.SO_RCVBUF, unix.SO_RCVBUFFORCE}, {unix.SO_SNDBUF, unix.SO_SNDBUFFORCE}} {
			if size, err := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, opt[0]); err == nil && size/2 < socketBufferSize {
				_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, opt[1], socketBufferSize)
			}
		}
	})
}
