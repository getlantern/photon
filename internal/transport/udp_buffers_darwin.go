package transport

// Darwin has no force option, and reports the size set.
const (
	udpRcvBufForce = 0
	udpSndBufForce = 0
)

func grantedBuffer(reported int) int { return reported }
