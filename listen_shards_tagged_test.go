//go:build photon_shard_tests

package quic

import (
	"os"
	"strconv"
	"testing"
)

func TestListenShardsFromEnvironment(t *testing.T) {
	want, err := strconv.Atoi(os.Getenv("PHOTON_LISTEN_SHARDS"))
	if err != nil || want < 1 {
		t.Skip("PHOTON_LISTEN_SHARDS not set")
	}
	if got := ListenShardsForTest(); got != want {
		t.Fatalf("listeners run %d shards, want %d", got, want)
	}
}
