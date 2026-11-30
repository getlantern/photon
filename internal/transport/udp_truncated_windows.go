//go:build windows

package transport

import (
	"errors"

	"golang.org/x/sys/windows"
)

// udpReadTruncated reports a read that failed only because the datagram was
// larger than the buffer: Windows returns WSAEMSGSIZE rather than truncating
// with a flag. The datagram is dropped and the socket stays usable.
func udpReadTruncated(err error) bool { return errors.Is(err, windows.WSAEMSGSIZE) }
