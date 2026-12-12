//go:build photonlabels

package transport

import (
	"context"
	"runtime/pprof"
	"strconv"
	"sync/atomic"
)

// With the photonlabels build tag, photon's own goroutines carry pprof labels:
// role (owner, reader, writer) and server, a number per UDPServer. A CPU
// profile can then be split by goroutine; docs/benchmarks/SCOREBOARD.md shows
// how.

// labelID is a UDPServer's server label.
type labelID string

var labelServers atomic.Int64

func newLabelID() labelID { return labelID(strconv.FormatInt(labelServers.Add(1), 10)) }

func labelGoroutine(role string, server labelID) {
	pprof.SetGoroutineLabels(pprof.WithLabels(context.Background(), pprof.Labels("role", role, "server", string(server))))
}
