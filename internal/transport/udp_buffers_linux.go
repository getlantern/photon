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
// so it's safe while before is at most that maximum. If the maximum can't
// be read, no plain request is made: any guess could be above the real
// maximum and shrink the buffer. The force option, tried first, still
// raises it for a privileged process.
func plainRequestSafe(opt, before int) bool {
	name := "/proc/sys/net/core/rmem_max"
	if opt == unix.SO_SNDBUF {
		name = "/proc/sys/net/core/wmem_max"
	}
	if b, err := os.ReadFile(name); err == nil {
		if max, err := strconv.Atoi(strings.TrimSpace(string(b))); err == nil {
			return before <= max
		}
	}
	return false
}
