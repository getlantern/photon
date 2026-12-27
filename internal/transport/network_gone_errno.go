//go:build !windows

package transport

import (
	"errors"
	"syscall"
)

// networkGone reports whether a write failed because this host has no route,
// link or source address for it now.
func networkGone(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case syscall.ENETUNREACH, syscall.EHOSTUNREACH, syscall.ENETDOWN, syscall.EHOSTDOWN, syscall.EADDRNOTAVAIL:
		return true
	}
	return false
}
