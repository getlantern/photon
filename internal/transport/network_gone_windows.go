package transport

import (
	"errors"
	"syscall"

	"golang.org/x/sys/windows"
)

// networkGone is as on other systems. Windows reports Winsock's own numbers,
// not the ones package syscall gives these names.
func networkGone(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case windows.WSAENETUNREACH, windows.WSAEHOSTUNREACH, windows.WSAENETDOWN, windows.WSAEHOSTDOWN, windows.WSAEADDRNOTAVAIL:
		return true
	}
	return false
}
