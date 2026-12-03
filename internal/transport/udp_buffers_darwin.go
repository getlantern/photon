package transport

import "math"

// Darwin has no force option, and reports the size set.
const (
	udpRcvBufForce = 0
	udpSndBufForce = 0
)

func grantedBuffer(reported int) int { return reported }

// systemBufferMaximum: Darwin rejects a request above kern.ipc.maxsockbuf
// outright rather than capping it, so a request for more can't lower a
// buffer, whatever the maximum.
func systemBufferMaximum(int) (int, bool) { return math.MaxInt, true }
