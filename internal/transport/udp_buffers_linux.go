package transport

import "golang.org/x/sys/unix"

// Linux can force a buffer past rmem_max and wmem_max, and reports twice
// the size set, the rest being its bookkeeping.
const (
	udpRcvBufForce = unix.SO_RCVBUFFORCE
	udpSndBufForce = unix.SO_SNDBUFFORCE
)

func grantedBuffer(reported int) int { return reported / 2 }
