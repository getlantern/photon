//go:build !windows

package transport

import (
	"errors"
	"runtime"
	"syscall"
)

// networkGone reports whether a write failed because this host has no route,
// link or source address for it now. Linux reports ENODEV on a socket bound to
// an interface since removed (SO_BINDTODEVICE), and EINVAL, also its error for
// a malformed send, when an IPv6 packet names a source address since removed.
// A connection that has been sending makes no malformed ones.
func networkGone(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case syscall.ENETUNREACH, syscall.EHOSTUNREACH, syscall.ENETDOWN, syscall.EHOSTDOWN, syscall.EADDRNOTAVAIL, syscall.ENODEV:
		return true
	case syscall.EINVAL:
		return runtime.GOOS == "linux" || runtime.GOOS == "android"
	}
	return false
}
