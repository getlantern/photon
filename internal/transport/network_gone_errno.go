//go:build !windows

package transport

import (
	"errors"
	"syscall"
)

// networkGone reports whether a write failed because this host has no route,
// link or source address for it now. Linux reports ENODEV on a socket bound to
// an interface since removed (SO_BINDTODEVICE). For its EINVAL see sourceGone.
func networkGone(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case syscall.ENETUNREACH, syscall.EHOSTUNREACH, syscall.ENETDOWN, syscall.EHOSTDOWN, syscall.EADDRNOTAVAIL, syscall.ENODEV:
		return true
	}
	return false
}
