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
// profile can then be split by goroutine, say the sending owner from the
// receiving one: go tool pprof -tagfocus role=owner,server=2.

var labelServers atomic.Int64

func newLabelID() string { return strconv.FormatInt(labelServers.Add(1), 10) }

func labelGoroutine(role, server string) {
	pprof.SetGoroutineLabels(pprof.WithLabels(context.Background(), pprof.Labels("role", role, "server", server)))
}
