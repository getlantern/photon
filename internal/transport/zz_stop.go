package transport

import (
	"fmt"
	"sync/atomic"
	"time"
)

// Scratch instrumentation: why the path sender stops. Never merge.
var stopNoData, stopCwnd, stopLedger, stopPacing, stopRoute atomic.Int64
var cwndSum, flightSum, rttSum, minRTTSum, pacingDelaySum atomic.Int64

func StopReset() {
	for _, v := range []*atomic.Int64{&stopNoData, &stopCwnd, &stopLedger, &stopPacing, &stopRoute, &cwndSum, &flightSum, &rttSum, &minRTTSum, &pacingDelaySum} {
		v.Store(0)
	}
}

func StopReport() string {
	c := max(stopCwnd.Load(), 1)
	p := max(stopPacing.Load(), 1)
	return fmt.Sprintf("stops: nodata=%d cwnd=%d ledger=%d pacing=%d route=%d | at cwnd stops: cwnd=%dB flight=%dB srtt=%v minrtt=%v | mean pacing delay=%v",
		stopNoData.Load(), stopCwnd.Load(), stopLedger.Load(), stopPacing.Load(), stopRoute.Load(),
		cwndSum.Load()/c, flightSum.Load()/c, time.Duration(rttSum.Load()/c), time.Duration(minRTTSum.Load()/c), time.Duration(pacingDelaySum.Load()/p))
}
