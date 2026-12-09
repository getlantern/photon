package transport

import (
	"net/netip"
	"testing"
	"time"
)

// A persistent candidate starts another round at its deadline, at twice the
// interval up to the cap, with its challenges cleared; another fails.
func TestPersistentCandidateRearms(t *testing.T) {
	tuple := pathTuple{netip.MustParseAddrPort("192.0.2.1:1"), netip.MustParseAddrPort("192.0.2.2:2")}
	now := time.Unix(100, 0)
	c, err := newUncreditedMigrationCandidate(tuple, now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.persistent = true
	want := time.Second
	for round := range 8 {
		c.validation.probes = []pathProbe{{token: [8]byte{byte(round)}}}
		now = c.validation.expires
		if c.expire(now) {
			t.Fatal("persistent candidate failed at round", round)
		}
		want = min(2*want, maxPersistentProbeInterval)
		if c.validation.state != PathValidating || c.validation.interval != want || c.validation.expires != now.Add(3*want) || len(c.validation.probes) != 0 {
			t.Fatal("round", round, c.validation.interval, want, len(c.validation.probes))
		}
	}
	c.persistent = false
	if !c.expire(c.validation.expires) {
		t.Fatal("a candidate no longer persistent kept validating")
	}
}
