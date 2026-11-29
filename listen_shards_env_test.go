package quic

import (
	"os"
	"strconv"
)

// PHOTON_LISTEN_SHARDS runs this package's tests with sharded listeners, e.g.
// PHOTON_LISTEN_SHARDS=8 go test -race .
func init() {
	if n, err := strconv.Atoi(os.Getenv("PHOTON_LISTEN_SHARDS")); err == nil && n > 0 {
		listenShards = n
	}
}
