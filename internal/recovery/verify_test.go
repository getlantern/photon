package recovery

import (
	"flag"
	"os"
	"testing"
)

// TestMain turns on the ECN evidence check for tests, not benchmarks: it
// walks the ledger, which would swamp what they measure.
func TestMain(m *testing.M) {
	flag.Parse()
	verifyECNEvidence = flag.Lookup("test.bench").Value.String() == ""
	os.Exit(m.Run())
}
