//go:build photon_shard_tests

package http3

import (
	"os"
	"strconv"
	"testing"

	quic "github.com/getlantern/photon"
)

// This binary imports photon rather than building its tests, so check that
// PHOTON_LISTEN_SHARDS reached it: otherwise a sharded CI run would pass on
// unsharded listeners.
func TestListenShardsFromEnvironment(t *testing.T) {
	want, err := strconv.Atoi(os.Getenv("PHOTON_LISTEN_SHARDS"))
	if err != nil || want < 1 {
		t.Skip("PHOTON_LISTEN_SHARDS not set")
	}
	if got := quic.ListenShardsForTest(); got != want {
		t.Fatalf("listeners run %d shards, want %d", got, want)
	}
}
