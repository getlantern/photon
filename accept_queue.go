package quic

import (
	"context"
	"errors"
	"io"
	"sync"

	engineStream "github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/transport"
)

// acceptQueue is one direction's streams prepared for AcceptStream without a
// round trip to the owner (docs/STREAM_API_COST.md, phase 2). The owner
// prepares a handle for each pending peer stream, up to maxPreparedAccepts,
// without accepting it in the engine, so a queued stream holds its credit and
// can't be released, as a pending one can't. AcceptStream takes the first,
// and the owner accepts taken streams, in order, on its next turn
// (acceptTaken), before it runs anything else for the connection, or before
// the connection fails (transport's fail runs the prepare hook first).
//
// Only a quiet stream is handed over before the owner attaches it. One the
// peer has already reset or stopped (stopped, marked by the owner) is
// attached first, as accept always did: attaching is what delivers those to
// the application's contexts and writes, and what returns a finished
// stream's credit.
type acceptQueue struct {
	mu       sync.Mutex
	prepared []*streamHandle // owner fills, in ID order
	stopped  []bool          // parallel to prepared: the peer sent STOP_SENDING
	taken    []*streamHandle // the application took these; the owner accepts them
	spare    []*streamHandle // owner only: the array acceptTaken swaps in, reused
	ready    chan struct{}   // made by a waiting AcceptStream, closed when prepared gains one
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
	c.raw.SetOnPeerStopped(c.markStopped)
	// Prepared streams the application never took mustn't keep their
	// buffers reachable through a closed connection.
	context.AfterFunc(c.ctx, c.dropPrepared)
	c.fillAccepts(false)
	c.fillAccepts(true)
}

// fillAccepts prepares pending peer streams of one direction until the
// queue is full, and wakes a waiting AcceptStream. Owner only.
func (c *Conn) fillAccepts(uni bool) {
	q := &c.accepts[directionIndex(uni)]
	q.mu.Lock()
	defer q.mu.Unlock()
	if c.ctx.Err() != nil {
		// dropPrepared has run, or runs next: prepare nothing it would miss.
		return
	}
	if c.raw.EarlyDataRejected() && !c.earlyStreamsRecovered {
		// Wake waiting acceptors to report the rejection.
		if q.ready != nil {
			close(q.ready)
			q.ready = nil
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
		id, recv, stopped, err := c.raw.PrepareAccept(uni, uint64(len(q.taken)+len(q.prepared)))
		if err != nil {
			break
		}
		h := c.newStreamHandle(id, true, !uni)
		h.recv = recv
		h.claimPending.Store(true) // until acceptTaken accepts it
		q.prepared = append(q.prepared, h)
		q.stopped = append(q.stopped, stopped)
		added = true
	}
	if added && q.ready != nil {
		close(q.ready)
		q.ready = nil
	}
}

// dropPrepared forgets the prepared streams once the connection's context
// has ended, from any goroutine. Taken ones belong to the application.
func (c *Conn) dropPrepared() {
	for d := range c.accepts {
		q := &c.accepts[d]
		q.mu.Lock()
		clear(q.prepared)
		q.prepared = q.prepared[:0]
		q.stopped = q.stopped[:0]
		q.mu.Unlock()
	}
}

// markStopped records that the peer stopped sending on a prepared stream.
// Owner only (SetOnPeerStopped).
func (c *Conn) markStopped(uni bool, id uint64) {
	q := &c.accepts[directionIndex(uni)]
	q.mu.Lock()
	for i, h := range q.prepared {
		if h.id == id {
			q.stopped[i] = true
		}
	}
	q.mu.Unlock()
}

// acceptTaken accepts, in order, the streams the application took, attaches
// them, and refills the queues. The owner runs it with createClaimed: before
// each command or wait for c, and at the start of each drain.
func (c *Conn) acceptTaken() {
	for d := range c.accepts {
		q := &c.accepts[d]
		uni := d == 1
		q.mu.Lock()
		list := q.taken
		q.taken = q.spare[:0]
		for _, h := range list {
			// A stream the application took before the connection ended is
			// already ended with it, as any stream is (Receive.End and Stop
			// keep a complete one readable): failing it here would discard
			// data the peer delivered in full.
			if err := c.acceptPreparedStream(h, uni); err != nil && c.raw.Err() == nil {
				h.failClaimed(err)
			}
			h.claimPending.Store(false)
		}
		refill := len(list) != 0 || q.more
		clear(list)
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
	if err := c.raw.AcceptPrepared(uni, h.id); err != nil {
		return err
	}
	return c.attachStream(h, true, !uni)
}

// takeAccepted is AcceptStream without the owner: it takes the first
// prepared stream, or waits for one. It reports errors as the owner's accept
// did: the caller's context, early data rejected and not yet recovered, and
// the connection's end, which wins over streams still prepared.
func (c *Conn) takeAccepted(ctx context.Context, uni bool) (*streamHandle, error) {
	q := &c.accepts[directionIndex(uni)]
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if c.ctx.Err() != nil {
			return nil, c.connectionError(transport.ErrEndpointClosed)
		}
		q.mu.Lock()
		// Under q.mu, which the rejection's fill takes after publishing it:
		// either this sees the rejection, or the fill closes the channel
		// this registers below.
		if c.raw.EarlyDataRejectedNow() && !c.earlyRecovered.Load() {
			q.mu.Unlock()
			return nil, Err0RTTRejected
		}
		if len(q.prepared) > 0 {
			h, stopped := q.prepared[0], q.stopped[0]
			copy(q.prepared, q.prepared[1:])
			q.prepared[len(q.prepared)-1] = nil
			q.prepared = q.prepared[:len(q.prepared)-1]
			copy(q.stopped, q.stopped[1:])
			q.stopped = q.stopped[:len(q.stopped)-1]
			q.taken = append(q.taken, h)
			q.mu.Unlock()
			if stopped || resetRecorded(h.recv) {
				// Attach it first, as accept always did (acceptQueue). The
				// stream is taken: return it whatever this reports, so it
				// isn't lost; the connection's end has ended it anyway.
				_ = c.server.DoConn(c.ctx, c.raw, func(*transport.ServerEndpoint) error { return nil })
				return h, nil
			}
			// The owner accepts it on its next turn: reads need nothing
			// from it, and a write nudges it anyway.
			c.server.NudgeLater(c.raw)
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
		case <-ctx.Done():
		case <-c.ctx.Done():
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
