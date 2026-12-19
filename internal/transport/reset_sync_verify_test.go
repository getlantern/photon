package transport

import (
	"flag"
	"os"
	"testing"
)

// TestMain turns on the fast paths' self-checks for tests, not benchmarks:
// each redoes the work its fast path skips, which would swamp what they
// measure, as recovery's evidence check would (recovery's TestMain).
func TestMain(m *testing.M) {
	flag.Parse()
	verify := flag.Lookup("test.bench").Value.String() == ""
	verifyResetSync = verify
	verifyBatchFast = verify
	verifyPathZero = verify
	verifySyncSkip = verify
	verifyLocalMatch = verify
	verifySettledSkip = verify
	os.Exit(m.Run())
}
