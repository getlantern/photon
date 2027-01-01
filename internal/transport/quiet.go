package transport

import (
	"slices"
	"time"
)

// quietInterval is how often a socket owner looks for connections that have
// gone quiet: one with no activity from one look to the next gives up its
// spare storage, so one to two intervals after its last. A connection's
// rings, caches and decoding storage grow to what its traffic needs and are
// reused packet after packet; most connections are idle most of the time, and
// after a 1 MiB transfer that storage was over half of what one held.
const quietInterval = time.Second

// quietWatch holds the connections with activity since they last gave up
// their spare storage. The owner needs its timer only while there are any.
type quietWatch struct {
	conns []*Conn
	due   time.Time // the next look; zero until the owner next arms its timer
}

// active records activity on c.
func (w *quietWatch) active(c *Conn) {
	c.quietActive = true
	if !c.quietWatched {
		c.quietWatched = true
		w.conns = append(w.conns, c)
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
	w.conns = slices.DeleteFunc(w.conns, func(c *Conn) bool {
		if c.quietActive {
			c.quietActive = false
			return false
		}
		c.quietWatched = false
		c.releaseSpareStorage()
		return true
	})
	if len(w.conns) == 0 {
		w.conns = nil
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
	if c.queuedBytes == 0 {
		for _, buffer := range c.sendBuffers {
			shareSendBuffer(buffer)
		}
		c.sendBuffers, c.cachedSendBufferBytes = nil, 0
	}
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

// releaseSpare drops an empty queue's array and fits the sent items' ring.
func (s *numberSpace) releaseSpare() {
	if len(s.queue) == 0 {
		s.queue, s.queueBase = nil, nil
	}
	s.sent.fit()
}
