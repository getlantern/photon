//go:build photon_shard_tests

package quic

import (
	"os"
	"strconv"
)

// In builds tagged photon_shard_tests, PHOTON_LISTEN_SHARDS sets how many
// shards ListenAddr runs a plain listener on. A tagged build, unlike a
// _test.go file, reaches every test binary that imports this package, so
// http3's tests run sharded too:
//
//	PHOTON_LISTEN_SHARDS=4 go test -race -tags photon_shard_tests . ./http3/...
func init() {
	if n, err := strconv.Atoi(os.Getenv("PHOTON_LISTEN_SHARDS")); err == nil && n > 0 {
		listenShards = n
	}
}

// ListenShardsForTest reports the listener shard count, so tests in other
// packages can confirm PHOTON_LISTEN_SHARDS took effect. It exists only in
// builds tagged photon_shard_tests.
func ListenShardsForTest() int { return listenShards }
