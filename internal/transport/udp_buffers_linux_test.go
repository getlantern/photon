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
	}
}
