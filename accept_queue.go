package quic

import (
	"context"
	"errors"
	"io"
	"sync"

	engineStream "github.com/getlantern/photon/internal/stream"
)

// acceptQueue is one direction's streams prepared for AcceptStream without a
// round trip to the owner (docs/STREAM_API_COST.md, phase 2). The owner
// prepares a handle for each pending peer stream, up to maxPreparedAccepts,
// without accepting it in the engine, so a queued stream holds its credit and
// can't be released, as a pending one can't. AcceptStream takes the first,
// and the owner accepts taken streams, in order, on its next turn
// (acceptTaken), before it runs anything else for the connection.
//
// The owner attaches a stream's watchers when it prepares it, so the peer's
// events (FIN, RESET_STREAM, STOP_SENDING) reach the handle's contexts as
// they happen, taken or not: only the engine's accept, which lets the stream
// be released and its credit return, waits for the take.
type acceptQueue struct {
	mu       sync.Mutex
	prepared []*streamHandle // owner fills, in ID order
	taken    []*streamHandle // the application took these; the owner accepts them
	spare    []*streamHandle // owner only: the array acceptTaken swaps in, reused
	ready    chan struct{}   // made by a waiting AcceptStream, closed when prepared gains one
	// rejected is the ready channel early data's rejection closed: its
	// waiters report the rejection even if recovery has finished by the
	// time they run.
	rejected chan struct{}
	// more records that the last fill stopped at the bound, so streams may
	// be pending beyond what it prepared.
	more bool
}

// maxPreparedAccepts bounds the streams prepared ahead in each direction, so
// a peer opening many streams, or one with a high ID, makes no more state
// than this until the application takes some.
const maxPreparedAccepts = 16

// installAccepts lets AcceptStream take prepared streams. Call it on the
// owner; it fills the queues with what is already pending.
func (c *Conn) installAccepts() {
	c.raw.SetOnAcceptable(c.fillAccepts)
	c.fillAccepts(false)
	c.fillAccepts(true)
}

// fillAccepts prepares pending peer streams of one direction until the
// queue is full, and wakes a waiting AcceptStream. Owner only: the engine
// runs it when streams arrive, when early data is rejected, and when the
// connection ends.
func (c *Conn) fillAccepts(uni bool) {
	q := &c.accepts[directionIndex(uni)]
	q.mu.Lock()
	defer q.mu.Unlock()
	if c.raw.Ended() != nil {
		// Drop what the application never took, so teardown keeps no buffer
		// for a reader that can't come (Unprepare); taken ones are its own.
		// Then wake waiters to report the end.
		for _, h := range q.prepared {
			c.raw.Unprepare(h.id)
		}
		clear(q.prepared)
		q.prepared = q.prepared[:0]
		q.wake()
		return
	}
	if c.raw.EarlyDataRejected() && !c.earlyStreamsRecovered {
		// Wake waiting acceptors to report the rejection. A later fill
		// while still rejected finds no channel and keeps this one marked.
		if q.ready != nil {
			q.rejected = q.ready
			q.wake()
		}
		return
	}
	added := false
	q.more = false
	for {
		if len(q.prepared) >= maxPreparedAccepts {
			q.more = true
			break
		}
		id, recv, err := c.raw.PrepareAccept(uni, uint64(len(q.taken)+len(q.prepared)))
		if err != nil {
			break
		}
		h := c.newStreamHandle(id, true, !uni)
		h.recv = recv
		if err := c.attachStream(h, true, !uni); err != nil {
			break
		}
		h.claimPending.Store(true) // until acceptTaken accepts it
		q.prepared = append(q.prepared, h)
		added = true
	}
	if added {
		q.wake()
	}
}

// wake wakes the acceptors waiting on the queue. Hold q.mu.
func (q *acceptQueue) wake() {
	if q.ready != nil {
		close(q.ready)
		q.ready = nil
	}
}

// acceptTaken completes, in order, the engine's acceptance of the streams
// the application took, which makes them eligible for release, and refills
// the queues. Their watchers were attached when they were prepared
// (fillAccepts). The owner runs it with createClaimed: before
// each command or wait for c, and at the start of each drain.
func (c *Conn) acceptTaken() {
	for d := range c.accepts {
		q := &c.accepts[d]
		uni := d == 1
		q.mu.Lock()
		list := q.taken
		q.taken = q.spare[:0]
		q.spare = nil
		more := q.more
		// Not held across the engine: a failure accepting one runs the
		// acceptable hook (Ended), which takes q.mu.
		q.mu.Unlock()
		for _, h := range list {
			// A stream the application took before the connection ended is
			// already ended with it through its watchers, and kept readable
			// if complete (retainCompletedReads keeps prepared streams):
			// failing it here would discard data the peer delivered in full.
			if err := c.acceptPreparedStream(h, uni); err != nil && c.raw.Err() == nil {
				h.failClaimed(err)
			}
			h.claimPending.Store(false)
		}
		refill := len(list) != 0 || more
		clear(list)
		q.mu.Lock()
		q.spare = list[:0]
		q.mu.Unlock()
		// Refill when streams were taken, or when the last fill stopped at
		// the bound, so streams may be pending beyond it. Early data's
		// recovery fills on its own (NextConnection).
		if refill {
			c.fillAccepts(uni)
		}
	}
}

func (c *Conn) acceptPreparedStream(h *streamHandle, uni bool) error {
	if c.raw.EarlyDataRejected() && !c.earlyStreamsRecovered {
		return Err0RTTRejected
	}
	return c.raw.AcceptPrepared(uni, h.id)
}

// takeAccepted is AcceptStream without the owner: it takes the first
// prepared stream, or waits for one. It reports errors as the owner's accept
// did: the caller's context, early data rejected and not yet recovered, and
// the connection's end, which wins over streams still prepared.
func (c *Conn) takeAccepted(ctx context.Context, uni bool) (*streamHandle, error) {
	q := &c.accepts[directionIndex(uni)]
	for {
		q.mu.Lock()
		// Under q.mu, so a stream isn't taken by a call already cancelled,
		// or after the connection's end has dropped the queue. The end is
		// the engine's, not the application's ConnContext, as the owner's
		// accept had it.
		if err := ctx.Err(); err != nil {
			q.mu.Unlock()
			return nil, err
		}
		if err := c.raw.Ended(); err != nil {
			q.mu.Unlock()
			return nil, c.connectionError(err)
		}
		// Under q.mu, which the rejection's fill takes after publishing it:
		// either this sees the rejection, or the fill closes the channel
		// this registers below.
		if c.raw.EarlyDataRejectedNow() && !c.earlyRecovered.Load() {
			q.mu.Unlock()
			return nil, Err0RTTRejected
		}
		if len(q.prepared) > 0 {
			h := q.prepared[0]
			copy(q.prepared, q.prepared[1:])
			q.prepared[len(q.prepared)-1] = nil
			q.prepared = q.prepared[:len(q.prepared)-1]
			q.taken = append(q.taken, h)
			q.mu.Unlock()
			// The owner accepts it on its next turn: reads need nothing from
			// it, the read that drains it reports to the owner, and a write
			// nudges it. Listed first, then checked for a reset: nothing more
			// from the application would wake the owner for a reset stream,
			// so wake it now to complete acceptance, which makes release
			// possible. A reset the owner handles after this check finds the
			// connection already listed for its next turn.
			c.server.NudgeLater(c.raw)
			if resetRecorded(h.recv) {
				c.server.Nudge(c.raw)
			}
			return h, nil
		}
		if q.ready == nil {
			q.ready = make(chan struct{})
		}
		ready := q.ready
		// When the last fill stopped at the bound, more streams may be
		// pending beyond it, behind streams taken but not yet accepted: wake
		// the owner to accept them and refill, rather than waiting for its
		// next turn. Otherwise a new stream's arrival fills the queue.
		wake := q.more && len(q.taken) != 0
		q.mu.Unlock()
		if wake {
			c.server.Nudge(c.raw)
		}
		select {
		case <-ready:
			q.mu.Lock()
			rejected := q.rejected == ready
			q.mu.Unlock()
			if rejected && ctx.Err() == nil {
				return nil, Err0RTTRejected
			}
		case <-ctx.Done():
		}
	}
}

// resetRecorded reports whether the peer has reset the receiving side r.
func resetRecorded(r *engineStream.Receive) bool {
	if r == nil {
		return false
	}
	err := r.TerminalError()
	return err != nil && !errors.Is(err, engineStream.ErrWouldBlock) && !errors.Is(err, io.EOF)
}
