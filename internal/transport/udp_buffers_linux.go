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
