package transport

import "time"

// quietInterval is how often a socket owner looks for connections that have
// gone quiet: one with no activity from one look to the next gives up its
// spare storage, so one to two intervals after its last. A connection's
// rings, caches and decoding storage grow to what its traffic needs and are
// reused packet after packet; most connections are idle most of the time, and
// after a 1 MiB transfer that storage was over half of what one held.
const quietInterval = time.Second

// quietWatch holds the connections that may have made spare storage
// since they last gave it up. The owner needs its timer only while there are any.
type quietWatch struct {
	conns []*Conn
	due   time.Time // the next look; zero until the owner next arms its timer
}

// A connection's quietPlace is one more than its index in conns, zero while
// it isn't watched, or quietRemoved once its endpoint has removed it.
const quietRemoved = -1

// active records activity on c.
func (w *quietWatch) active(c *Conn) {
	c.quietActive = true
	w.watch(c)
}

// watch has the next look visit c. By itself it is for a packet c rejected:
// that isn't activity, so junk can't keep c's storage, but c may have made
// decoding storage for it.
func (w *quietWatch) watch(c *Conn) {
	if c.quietPlace == 0 {
		w.conns = append(w.conns, c)
		c.quietPlace = len(w.conns)
	}
}

// remove stops watching c, for good: a closed connection has nothing to
// release, and the watch would keep it from being collected.
func (w *quietWatch) remove(c *Conn) {
	if c.quietPlace > 0 {
		w.unwatch(c)
	}
	c.quietPlace = quietRemoved
}

// unwatch takes c, which is watched, out of conns, moving the last into its
// place.
func (w *quietWatch) unwatch(c *Conn) {
	i, last := c.quietPlace-1, len(w.conns)-1
	w.conns[i] = w.conns[last]
	w.conns[i].quietPlace = i + 1
	w.conns[last] = nil
	w.conns = w.conns[:last]
	c.quietPlace = 0
	if last == 0 {
		w.conns = nil
	}
}

// deadline returns when to look next, or zero if no connection needs it.
func (w *quietWatch) deadline() time.Time {
	if len(w.conns) == 0 {
		return time.Time{}
	}
	if w.due.IsZero() {
		w.due = time.Now().Add(quietInterval)
	}
	return w.due
}

// look has each connection quiet since the last look release its spare
// storage, if it is time to.
func (w *quietWatch) look(now time.Time) {
	if w.due.IsZero() || now.Before(w.due) {
		return
	}
	w.due = time.Time{}
	// From the end, as unwatch fills a place from there.
	for i := len(w.conns) - 1; i >= 0; i-- {
		c := w.conns[i]
		if c.quietActive {
			c.quietActive = false
			continue
		}
		w.unwatch(c)
		c.releaseSpareStorage()
	}
}

// releaseSpareStorage lets go of storage the connection keeps only to reuse,
// and shrinks its rings to what they hold. It changes nothing a peer or the
// application could observe; the next packets allocate what they need again.
// Owner only, and not while a packet is being handled: its plaintext and
// frames are in this storage.
func (c *Conn) releaseSpareStorage() {
	if c.closed {
		return // released already
	}
	c.received.release()
	clear(c.decodeScratch)
	c.decodeScratch = nil
	clear(c.decodeFrames[:cap(c.decodeFrames)])
	c.decodeFrames = nil
	c.ackScratch = nil
	for _, buffer := range c.sendBuffers { // free ones; queued data has its own
		shareSendBuffer(buffer)
	}
	c.sendBuffers, c.cachedSendBufferBytes = nil, 0
	for i := range c.spaces {
		c.spaces[i].releaseSpare()
	}
	if c.recovery != nil {
		c.recovery.ReleaseSpare()
	}
	if c.multipath == nil {
		return
	}
	for _, entry := range c.multipath.order {
		if app := entry.state.application; app != nil {
			app.ackScratch = nil
			app.space.releaseSpare()
			app.sent.ReleaseSpare()
		}
	}
}

// releaseSpare drops an empty queue's array, the item the last priority scan
// remembered (it may have been delivered since; the next scan is a full one)
// and an emptied map, which keeps its largest size. It fits the sent items'
// ring.
func (s *numberSpace) releaseSpare() {
	if len(s.queue) == 0 {
		s.queue, s.queueBase = nil, nil
	}
	s.uniformTail = nil
	if len(s.untracked) == 0 {
		s.untracked = nil
	}
	s.sent.fit()
}
