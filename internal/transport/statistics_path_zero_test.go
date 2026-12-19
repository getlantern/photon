package transport

import (
	"net/netip"
	"testing"
)

// publishStatistics reads a lone path zero's recovery and congestion without
// checking the path is usable, because path zero holds the base engine's own
// (path_adoption.go), what an unusable path fell back to. A change that gives
// path zero objects of its own must revisit publishStatistics.
func TestPathZeroHoldsBaseRecovery(t *testing.T) {
	c, peer := testPair(t, 1, streamParameters())
	drivePair(t, c, peer, false, false)
	local, remote := netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.2:444")
	if err := c.activateBasePath(local, remote); err != nil {
		t.Fatal(err)
	}
	state, ok := c.multipath.only()
	if !ok || state.application == nil {
		t.Fatal("no lone path zero")
	}
	if state.application.sent != c.recovery || state.application.congestion != c.congestion {
		t.Fatal("path zero has recovery or congestion of its own")
	}
	c.publishStatistics()
	got := c.Statistics()
	if got.CongestionWindow != c.congestion.Window() || got.SmoothedRTT != c.recovery.RTT.Smoothed {
		t.Fatalf("statistics %+v", got)
	}
}
