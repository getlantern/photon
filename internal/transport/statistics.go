package transport

import (
	"sync"
	"time"
)

// ConnectionStats is an immutable snapshot of connection accounting and one
// selected path's RTT. Counters exclude UDP and other outer framing.
type ConnectionStats struct {
	MinRTT, LatestRTT, SmoothedRTT, MeanDeviation time.Duration
	// CongestionWindow is the sender's byte limit on the path RTT describes.
	CongestionWindow               uint64
	BytesSent, PacketsSent         uint64
	BytesReceived, PacketsReceived uint64
	BytesLost, PacketsLost         uint64
}

type statisticsPublication struct {
	mu    sync.RWMutex
	value ConnectionStats
}

// Statistics is safe concurrently with owner operations, including shutdown.
func (c *Conn) Statistics() ConnectionStats {
	c.statistics.mu.RLock()
	defer c.statistics.mu.RUnlock()
	return c.statistics.value
}

// publishDatagramStatistics publishes after a datagram on the path engine.
// One that only carried STREAM data on a settled path (settledStreamData)
// changed only the received counters: sends, ACKs, timers and path events,
// which change the rest, publish everything as they happen.
func (c *Conn) publishDatagramStatistics() {
	if !c.settledStreamData || c.closed {
		c.publishStatistics()
		return
	}
	c.settledStreamData = false
	c.statistics.mu.Lock()
	c.statistics.value.BytesReceived, c.statistics.value.PacketsReceived = c.receivedTotals.bytes, c.receivedTotals.packets
	c.statistics.mu.Unlock()
}

// publishStatistics runs only on the owner, at completed network/timer events.
// Readers never inspect mutable recovery/path state or submit owner commands.
func (c *Conn) publishStatistics() {
	if c.closed {
		return
	} // Retain the snapshot taken before disposal.
	s := ConnectionStats{
		BytesSent: c.sentTotals.bytes, PacketsSent: c.sentTotals.packets,
		BytesReceived: c.receivedTotals.bytes, PacketsReceived: c.receivedTotals.packets,
		BytesLost:   c.loss.declaredBytes - min(c.loss.declaredBytes, c.loss.recoveredBytes),
		PacketsLost: c.loss.declaredPackets - min(c.loss.declaredPackets, c.loss.recoveredPackets),
	}
	r, congestion := c.recovery, c.congestion
	if c.multipath != nil {
		// Runs for every datagram. On one path, survivingPath's usable check
		// (the path's connection-ID state) was most of this function's cost
		// and changes nothing: path zero holds the base engine's recovery and
		// congestion (path_adoption.go), what an unusable path falls back to.
		if state, ok := c.multipath.only(); ok {
			if state.application != nil && c.multipath.abandonment(0) == nil {
				r, congestion = state.application.sent, state.application.congestion
			}
		} else if id, ok := c.survivingPath(^uint64(0)); ok {
			r, congestion = c.multipath.path(id).application.sent, c.multipath.path(id).application.congestion
		}
	}
	if congestion != nil {
		s.CongestionWindow = congestion.Window()
	}
	if r != nil && r.RTT.Sampled {
		s.MinRTT, s.LatestRTT = r.RTT.Minimum, r.RTT.Latest
		s.SmoothedRTT, s.MeanDeviation = r.RTT.Smoothed, r.RTT.Variation
	}
	c.statistics.mu.Lock()
	c.statistics.value = s
	c.statistics.mu.Unlock()
}
