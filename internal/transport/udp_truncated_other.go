//go:build !windows

package transport

// udpReadTruncated reports a read that failed only because the datagram was
// larger than the buffer. Elsewhere truncation isn't an error: it is reported
// with MSG_TRUNC (udpPayloadTruncated) or not at all.
func udpReadTruncated(error) bool { return false }
