package transport

import "time"

// receiveWindowSample tracks application consumption, never RESET_STREAM credit
// release. Its owner supplies validated current/maximum windows and a measured
// RTT. It proposes capacity only; buffer growth and advertised credit remain
// separate, fallible operations on the connection owner.
type receiveWindowSample struct {
	start    time.Time
	consumed uint64
}

func (s *receiveWindowSample) consume(n int, current, maximum uint64, rtt time.Duration, now time.Time) uint64 {
	if n <= 0 || current == 0 || maximum <= current {
		return current
	}
	if rtt <= 0 || now.IsZero() {
		*s = receiveWindowSample{}
		return current
	}
	if s.start.IsZero() || now.Before(s.start) {
		s.start, s.consumed = now, 0
		// The first read establishes the observation epoch, rather than claiming
		// that already-buffered data arrived during a zero-length sample.
		return current
	}
	// Clamp to the decision threshold so even a large application read cannot
	// overflow the sample or trigger multiple doublings in one observation.
	threshold := current/2 + current%2
	s.consumed += min(uint64(n), threshold-s.consumed)
	if s.consumed < threshold {
		return current
	}
	elapsed := now.Sub(s.start)
	s.start, s.consumed = now, 0
	// Avoid overflowing time.Duration when the caller supplies a large RTT.
	if elapsed > rtt && elapsed-rtt > rtt {
		return current
	}
	return current + min(current, maximum-current)
}

func (c *Conn) growReceiveWindows(s *streamState, n int, now time.Time) error {
	rtt := time.Duration(0)
	if c.recovery.RTT.Sampled {
		rtt = c.recovery.RTT.Smoothed
	}
	if c.multipath != nil && c.confirmed {
		// The window must cover what is in flight on the slowest path that
		// carries data: tuned to the fastest, it holds the slower paths'
		// data back behind in-order delivery.
		rtt = 0
		for id, path := range c.multipath.all() {
			if c.multipath.abandonment(id) != nil || path.application == nil {
				continue
			}
			if sample := path.application.sent.RTT; sample.Sampled && sample.Smoothed > rtt {
				rtt = sample.Smoothed
			}
		}
	}
	leastConnection := uint64(0)
	if final, stalled := s.receive.GrowthState(); !final {
		window := s.windowSample.consume(n, s.window, c.config.MaxStreamReceiveWindow, rtt, now)
		// Loss holds reads up, which makes the application look slow to the
		// sample just when the window must be larger, to keep the sender going
		// while a lost packet is sent again. So a gap that held up half the
		// window doubles it too. The connection's window keeps half as much
		// again as the stream's, or it would hold the stream back instead.
		if window == s.window && stalled > 0 && stalled >= s.window/2 {
			window += min(window, max(c.config.MaxStreamReceiveWindow, window)-window)
			leastConnection = min(window+window/2, c.config.MaxConnectionReceiveWindow)
		}
		if window > s.window {
			if err := s.receive.Grow(int(window)); err != nil {
				return err
			}
			s.window = window
		}
	}
	window := max(c.streams.windowSample.consume(n, c.streams.window, c.config.MaxConnectionReceiveWindow, rtt, now), leastConnection)
	if window > c.streams.window && c.allowConnectionWindowIncrease != nil && !c.allowConnectionWindowIncrease(window-c.streams.window) {
		return nil
	}
	c.streams.window = window
	return nil
}

// SetConnectionWindowPolicy must run on the serialized connection owner.
// The callback may veto growth but must not block or reenter the engine.
func (c *Conn) SetConnectionWindowPolicy(policy func(uint64) bool) {
	c.allowConnectionWindowIncrease = policy
}
