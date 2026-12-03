package transport

import (
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Linux can force a buffer past rmem_max and wmem_max, and reports twice
// the size set, the rest being its bookkeeping.
const (
	udpRcvBufForce = unix.SO_RCVBUFFORCE
	udpSndBufForce = unix.SO_SNDBUFFORCE
)

func grantedBuffer(reported int) int { return reported / 2 }

// plainRequestSafe reports whether a plain request can't lower a buffer of
// size before: the kernel grants min(socketBufferSize, the system maximum),
// so it's safe while before is at most that maximum. The maximum is read
// from /proc where it's visible. In a container's network namespace it
// isn't, so a throwaway socket asks for before instead: a grant of all of
// it shows the maximum is at least that. Nothing touches the real socket
// until that's known.
func plainRequestSafe(opt, before int) bool {
	if max, ok := systemBufferMaximum(opt); ok {
		return before <= max
	}
	return maximumAtLeast(opt, before)
}

// systemBufferMaximum reads the system maximum a plain request is capped
// at (rmem_max or wmem_max), reporting false where it can't be read.
func systemBufferMaximum(opt int) (int, bool) {
	name := "/proc/sys/net/core/rmem_max"
	if opt == unix.SO_SNDBUF {
		name = "/proc/sys/net/core/wmem_max"
	}
	if b, err := os.ReadFile(name); err == nil {
		if max, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil {
			return max, true
		}
	}
	return 0, false
}

// maximumAtLeast reports whether a plain request for size is granted in
// full, on a throwaway socket.
func maximumAtLeast(opt, size int) bool {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return false
	}
	defer unix.Close(fd)
	if unix.SetsockoptInt(fd, unix.SOL_SOCKET, opt, size) != nil {
		return false
	}
	reported, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, opt)
	return err == nil && grantedBuffer(reported) >= size
}
