//go:build !windows

package transport

import (
	"net"
	"syscall"
	"testing"
)

// errNetworkGone is what a write fails with here when there is no route.
const errNetworkGone = syscall.ENETUNREACH

func TestNetworkGone(t *testing.T) {
	for err, want := range map[error]bool{
		syscall.ENETUNREACH: true, syscall.EHOSTUNREACH: true, syscall.ENETDOWN: true,
		syscall.EHOSTDOWN: true, syscall.EADDRNOTAVAIL: true, syscall.ENODEV: true,
		syscall.EINVAL: false, syscall.EPERM: false, syscall.EMSGSIZE: false, net.ErrClosed: false,
	} {
		if got := networkGone(&net.OpError{Op: "write", Err: err}); got != want {
			t.Errorf("%v: %v, want %v", err, got, want)
		}
	}
}
