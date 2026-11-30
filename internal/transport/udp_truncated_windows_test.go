//go:build windows

package transport

import (
	"errors"
	"net"
	"os"
	"testing"

	"golang.org/x/sys/windows"
)

// A read that failed with WSAEMSGSIZE, as the net package wraps it, counts as
// a truncated datagram; other errors don't.
func TestUDPReadTruncatedWindows(t *testing.T) {
	tooLarge := &net.OpError{Op: "read", Net: "udp", Err: os.NewSyscallError("wsarecvfrom", windows.WSAEMSGSIZE)}
	if !udpReadTruncated(tooLarge) {
		t.Fatal("WSAEMSGSIZE not recognized")
	}
	if udpReadTruncated(net.ErrClosed) || udpReadTruncated(errors.New("other")) {
		t.Fatal("other errors treated as truncation")
	}
}
