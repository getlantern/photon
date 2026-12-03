package transport

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

// The system maximum is read where /proc shows it, and a plain request is
// made only up to it: above it, only the force option may go.
func TestSystemBufferMaximum(t *testing.T) {
	for _, c := range []struct {
		opt  int
		file string
	}{{unix.SO_RCVBUF, "rmem_max"}, {unix.SO_SNDBUF, "wmem_max"}} {
		b, err := os.ReadFile("/proc/sys/net/core/" + c.file)
		if err != nil {
			if _, known := systemBufferMaximum(c.opt); known {
				t.Fatal(c.file, "unreadable, yet reported known")
			}
			continue
		}
		want, err := strconv.Atoi(strings.TrimSpace(string(b)))
		if err != nil {
			t.Fatal(err)
		}
		if got, known := systemBufferMaximum(c.opt); !known || got != want {
			t.Fatal(c.file, got, known, "want", want)
		}
		if !plainRequestSafe(c.opt, want) || plainRequestSafe(c.opt, want+1) {
			t.Fatal(c.file, ": a plain request must be safe up to the maximum and not past it")
		}
	}
}

// Where /proc hides the maximum, a throwaway socket finds it: a size at the
// maximum is granted whole, one past it isn't, so a buffer above the
// maximum, which a plain request would cap lower, never gets one.
func TestMaximumAtLeastMatchesTheSystemMaximum(t *testing.T) {
	for _, opt := range []int{unix.SO_RCVBUF, unix.SO_SNDBUF} {
		max, ok := systemBufferMaximum(opt)
		if !ok {
			if !maximumAtLeast(opt, 16<<10) {
				t.Fatal("a small size was refused")
			}
			continue
		}
		if !maximumAtLeast(opt, max) {
			t.Fatal("the maximum itself was not granted", max)
		}
		if maximumAtLeast(opt, max+1) {
			t.Fatal("a size past the maximum was granted", max+1)
		}
	}
}
