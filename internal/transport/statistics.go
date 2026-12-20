package transport

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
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

// statisticsPublication is the snapshot Statistics returns. The received
// counters live apart from the rest, so that the publish after a settled
// STREAM-only datagram (publishDatagramStatistics) stores them without the
// mutex; mu guards value, whose received counters are unused. A sequence
// brackets every publication, full or counters-only: the owner, the only
// writer, makes it odd, stores, and makes it even again, and Statistics
// retries a read the sequence shows overlapped one, so a snapshot never
// mixes two publications (docs/RECEIVE_FAST_PATH.md, stage 3).
type statisticsPublication struct {
	seq                            atomic.Uint64
	mu                             sync.RWMutex
	value                          ConnectionStats
	bytesReceived, packetsReceived atomic.Uint64
}

// Statistics is safe concurrently with owner operations, including shutdown.
func (c *Conn) Statistics() ConnectionStats {
	p := &c.statistics
	for {
		seq := p.seq.Load()
		if seq&1 != 0 {
			runtime.Gosched() // a publication is under way
			continue
		}
		p.mu.RLock()
		s := p.value
		p.mu.RUnlock()
		s.BytesReceived, s.PacketsReceived = p.bytesReceived.Load(), p.packetsReceived.Load()
		if p.seq.Load() == seq {
			return s
		}
	}
}

// publishReceivedStatistics publishes the received counters alone.
func (c *Conn) publishReceivedStatistics() {
	p := &c.statistics
	p.seq.Add(1)
	p.publishReceived(c.receivedTotals)
	p.seq.Add(1)
}

// publishReceived stores the received counters, inside a publication.
func (p *statisticsPublication) publishReceived(totals receiveAccounting) {
	p.bytesReceived.Store(totals.bytes)
	p.packetsReceived.Store(totals.packets)
}

// publishDatagramStatistics publishes after a datagram on the path engine.
// One that only carried STREAM data on a settled path (settledStreamData)
// changed only the received counters: sends, ACKs, timers and path events,
// which change the rest, publish everything as they happen.
func (c *Conn) publishDatagramStatistics() {
	if !c.settledStreamData || c.closed || c.statisticsSource() != c.statsSource || c.statsSource == nil {
		c.settledStreamData = false
		c.publishStatistics()
		return
	}
	c.settledStreamData = false
	c.publishReceivedStatistics()
	if verifySettledSkip {
		fast := c.Statistics()
		c.publishStatistics()
		if full := c.Statistics(); full != fast {
			panic(fmt.Sprintf("quic: settled STREAM data published %+v, a full publish %+v", fast, full))
		}
	}
}

// verifySettledSkip makes a settled STREAM-only packet (settledStreamData)
// arm its path and publish in full anyway and check that changed nothing:
// the skip rests on which events change the timer's and the snapshot's
// inputs, so one added without arming or publishing fails a test instead
// of leaving a stale deadline. Tests set it (TestMain).
var verifySettledSkip bool

// verifySkippedArm arms path id as the skipped arm would have and panics if
// that changed its timer.
func (c *Conn) verifySkippedArm(id uint64, now time.Time) {
	app := c.multipath.path(id).application
	before := *app.timer
	c.armPathRecovery(id, now)
	if *app.timer != before {
		panic(fmt.Sprintf("quic: skipped recovery arm on path %d would have moved the timer from %+v to %+v", id, before, *app.timer))
	}
}

// statisticsSource is the lone path statistics describe, or nil when the
// connection has several paths or none usable: then only a full publish
// chooses. A counters-only publish needs it unchanged since the last full one
// (statsSource), so a path's abandonment or failure, which may not publish,
// can't leave the snapshot describing a path it no longer uses.
func (c *Conn) statisticsSource() *pathApplication {
	if c.multipath == nil {
		return nil
	}
	if state, ok := c.multipath.only(); ok && state.application != nil && c.multipath.abandonment(0) == nil {
		return state.application
	}
	return nil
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
	c.statsSource = c.statisticsSource()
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
	p := &c.statistics
	p.seq.Add(1)
	p.mu.Lock()
	p.value = s
	p.mu.Unlock()
	p.publishReceived(c.receivedTotals)
	p.seq.Add(1)
}
