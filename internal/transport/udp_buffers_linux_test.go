package transport

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// A plain request is made only where the kernel's cap can't bring the
// buffer below what it already is: up to the system maximum, and not
// above it, where only the force option may go.
func TestPlainRequestSafeAtTheSystemMaximum(t *testing.T) {
	for _, c := range []struct {
		opt  int
		file string
	}{{unix.SO_RCVBUF, "rmem_max"}, {unix.SO_SNDBUF, "wmem_max"}} {
		b, err := os.ReadFile("/proc/sys/net/core/" + c.file)
		if err != nil {
			t.Skip("no", c.file, err)
		}
		max, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err != nil {
			t.Fatal(err)
		}
		if !plainRequestSafe(c.opt, max) {
			t.Fatal(c.file, ": a buffer at the maximum must take a plain request")
		}
		if plainRequestSafe(c.opt, max+1) {
			t.Fatal(c.file, ": a buffer above the maximum must not take a plain request, which would cap it lower")
		}
	}
}
