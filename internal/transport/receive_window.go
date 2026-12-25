package transport

import (
	"time"

	"github.com/getlantern/photon/internal/stream"
)

// receiveWindowSample tracks application consumption, never RESET_STREAM credit
// release. Its owner supplies validated current/maximum windows and a measured
// RTT. It proposes capacity only; buffer growth and advertised credit remain
// separate, fallible operations on the connection owner.
type receiveWindowSample struct {
	start    time.Time
	consumed uint64
	burst    bool // a quarter came too fast to be a rate: decide at half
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
		*s = receiveWindowSample{start: now}
		// The first read establishes the observation epoch, rather than claiming
		// that already-buffered data arrived during a zero-length sample.
		return current
	}
	// Decide once a quarter of the window is consumed: a sender's rate doubles
	// each round as it starts, and a longer sample averages in the slow rounds
	// and grows the window too late. One read can bring more, which counts up
	// to half, so that even a large application read cannot overflow the
	// sample or trigger multiple doublings in one observation.
	most := current/2 + current%2
	s.consumed += min(uint64(n), most-s.consumed)
	elapsed, consumed := now.Sub(s.start), s.consumed
	// Reads faster than the whole window in a round trip are a burst, which
	// says little about the rate: wait for half, however long that takes, or
	// the next small read would pass the burst off as a rate.
	if consumed < (current+3)/4 {
		return current
	}
	s.burst = s.burst || float64(elapsed)*float64(current) < float64(consumed)*float64(rtt)
	if s.burst && consumed < most {
		return current
	}
	*s = receiveWindowSample{start: now}
	// Grow at a quarter of the window a round trip or faster.
	if float64(elapsed)*float64(current) > 4*float64(consumed)*float64(rtt) {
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
	// Loss holds reads up, which makes the application look slow to the samples
	// just when a window must be larger, to keep the sender going while a lost
	// packet is sent again. So a window also doubles when gaps held up half of
	// it. growWindowsInGap does so sooner, but not if the application began to
	// wait only once that data was there.
	// Such growth needs reads as growWindowsInGap does: a gap may have closed
	// only in part, or in another stream.
	read, stalled := s.receive.Consumed(), uint64(0)
	_, final := s.receive.FinalSize()
	if read >= s.gapGrowAt {
		final, stalled = s.receive.GrowthState()
	}
	if !final {
		window := s.windowSample.consume(n, s.window, c.config.MaxStreamReceiveWindow, rtt, now)
		if window == s.window && stalled > 0 && stalled >= window/2 {
			window += min(window, max(c.config.MaxStreamReceiveWindow, window)-window)
			s.gapGrowAt = read + window/4
		}
		if window > s.window {
			if err := s.receive.Grow(int(window)); err != nil {
				return err
			}
			s.window = window
		}
	}
	window := c.streams.windowSample.consume(n, c.streams.window, c.config.MaxConnectionReceiveWindow, rtt, now)
	read = c.streams.receive.Read()
	byStall := false
	if read >= c.streams.gapGrowAt {
		stalled = c.streams.receive.TakeStalled() // across all its streams
		if window == c.streams.window && stalled > 0 && stalled >= window/2 {
			window += min(window, max(c.config.MaxConnectionReceiveWindow, window)-window)
			byStall = window > c.streams.window
		}
	}
	if window > c.streams.window && c.allowConnectionWindowIncrease != nil && !c.allowConnectionWindowIncrease(window-c.streams.window) {
		return nil
	}
	if byStall {
		c.streams.gapGrowAt = read + window/4
	}
	c.streams.window = window
	return nil
}

// growWindowsInGap doubles a window, and grants the credit, once data waiting
// behind gaps fills a quarter of it. No read can grow the window while a gap
// is open, yet the sender needs a round trip or more to fill it, and would
// run out of credit meanwhile. id is the stream that just received data.
//
// A window doubles this way again only once the application has read a quarter
// of its new size. Once covers most of what more would, and a peer that never
// fills a gap can't have the receiver buffer the maximum windows for an
// application that has read next to nothing. Only bytes read count: a reset
// also consumes credit, for data its sender may never have sent.
func (c *Conn) growWindowsInGap(id uint64, s *streamState, pushed stream.PushedState) error {
	read := s.receive.Consumed()
	window, most := s.window, c.config.MaxStreamReceiveWindow
	if !pushed.FinalKnown && window > 0 && window < most && read >= s.gapGrowAt && pushed.HeldUp >= (window+3)/4 {
		window += min(window, most-window)
		if err := s.receive.Grow(int(window)); err != nil {
			return c.fail(err)
		}
		s.window, s.gapGrowAt = window, read+window/4
		if err := c.advertiseStreamWindow(id, s, 1); err != nil {
			return err
		}
	}
	read = c.streams.receive.Read()
	window, most = c.streams.window, c.config.MaxConnectionReceiveWindow
	if window > 0 && window < most && read >= c.streams.gapGrowAt && c.streams.receive.HeldUp() >= (window+3)/4 {
		more := min(window, most-window)
		// Even if the policy refuses: it isn't asked for every packet the gap
		// holds up.
		c.streams.gapGrowAt = read + (window+more)/4
		if c.allowConnectionWindowIncrease != nil && !c.allowConnectionWindowIncrease(more) {
			return nil
		}
		c.streams.window = window + more
		return c.advertiseConnectionWindow(s, 1)
	}
	return nil
}

// SetConnectionWindowPolicy must run on the serialized connection owner.
// The callback may veto growth but must not block or reenter the engine.
func (c *Conn) SetConnectionWindowPolicy(policy func(uint64) bool) {
	c.allowConnectionWindowIncrease = policy
}
