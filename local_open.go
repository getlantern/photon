package quic

import (
	"context"
	"fmt"
	"sync"
)

// localOpens is one direction's local stream opens. An open within the
// allowance the engine publishes (transport.Conn.OpenableStreams) claims its
// ID here and returns without the owner; the owner creates claimed streams in
// the engine, in order, before it runs anything else for the connection
// (createClaimed). Opens beyond the allowance go through the owner, taking
// their IDs from the same count (docs/WAKEUPS.md, phase C).
type localOpens struct {
	mu      sync.Mutex
	opened  uint64          // streams of this direction opened, by either path
	pending []*streamHandle // claimed, for the owner to create
	spare   []*streamHandle // owner only: the array createClaimed swaps in, reused
	// waiting counts OpenStreamSync calls parked on the owner. While any
	// are, claims decline, so a slot MAX_STREAMS frees goes to the waiters
	// first, in the owner's turn, not to a later open that claims it before
	// their retry runs.
	waiting int
}

// maxPendingClaims bounds the claims waiting for the owner in each direction.
// The owner creates them all in one step, outside the drain's byte budget;
// opens beyond the bound go through the owner, which creates the pending
// ones first, so a burst of opens can't stall the owner's other work.
const maxPendingClaims = 64

func directionIndex(uni bool) int {
	if uni {
		return 1
	}
	return 0
}

// installOpens lets the application open streams without the owner: the
// owner creates claimed streams first, and runs c's drain, which the claim
// nudges, even before c has a stream. Call it on the owner.
func (c *Conn) installOpens() {
	c.raw.SetPrepare(c.createClaimed)
	c.registerDrain()
	// The owner may stop before it drains a late claim's nudge: fail what's
	// still pending when the connection ends, so nothing is left claimed.
	context.AfterFunc(c.ctx, func() { c.dropClaims(context.Cause(c.ctx)) })
	// Untimed reads wait on their streams alone, and the context can end
	// without any stream learning of it (an application's ConnContext).
	context.AfterFunc(c.ctx, c.wakeWaitingReads)
}

// dropClaims fails every pending claim with err. It runs once the
// connection's context has ended, with its cause, from any goroutine;
// claimOpen checks that context under the same lock, so no claim is added
// after.
func (c *Conn) dropClaims(err error) {
	for d := range c.opens {
		o := &c.opens[d]
		o.mu.Lock()
		for _, h := range o.pending {
			h.failClaimed(err)
			h.claimPending.Store(false)
		}
		clear(o.pending)
		o.pending = o.pending[:0]
		o.mu.Unlock()
	}
}

// claimOpen opens a local stream without the owner, if the allowance has
// room, and nudges the owner to create it. It returns nil when the open must
// go through the owner.
func (c *Conn) claimOpen(uni bool) *streamHandle {
	o := &c.opens[directionIndex(uni)]
	o.mu.Lock()
	if o.waiting != 0 || len(o.pending) >= maxPendingClaims || c.ctx.Err() != nil || o.opened >= c.raw.OpenableStreams(uni) {
		o.mu.Unlock()
		return nil
	}
	h := c.newStreamHandle(c.raw.LocalStreamID(uni, o.opened), !uni, true)
	if !uni {
		// Reads wait on this receive state until data or an error arrives;
		// the owner's creating the stream doesn't wake them.
		if h.recv = c.raw.NewClaimedReceive(); h.recv == nil {
			o.mu.Unlock()
			return nil
		}
	}
	h.claimPending.Store(true)
	o.opened++
	o.pending = append(o.pending, h)
	o.mu.Unlock()
	c.server.Nudge(c.raw)
	return h
}

// parkOpen counts an OpenStreamSync waiting on the owner until the returned
// function is called.
func (c *Conn) parkOpen(uni bool) func() {
	o := &c.opens[directionIndex(uni)]
	o.mu.Lock()
	o.waiting++
	o.mu.Unlock()
	return func() {
		o.mu.Lock()
		o.waiting--
		o.mu.Unlock()
	}
}

// createClaimed creates every claimed stream. The owner runs it before each
// command or wait for c (transport.Conn.SetPrepare), at the start of each
// drain, which a claim nudges, and before committing to a stream claimed
// during a drain (drainStream).
func (c *Conn) createClaimed() {
	for d := range c.opens {
		o := &c.opens[d]
		o.mu.Lock()
		c.createClaimedLocked(o, d == 1)
		o.mu.Unlock()
	}
}

// createClaimedLocked creates o's claimed streams, in the order their IDs
// were taken. Call it on the owner, holding o.mu.
func (c *Conn) createClaimedLocked(o *localOpens, uni bool) {
	if len(o.pending) == 0 {
		return
	}
	list := o.pending
	o.pending = o.spare[:0]
	for _, h := range list {
		err := c.openClaimed(h, uni)
		if err != nil {
			h.failClaimed(err)
		}
		h.claimPending.Store(false)
	}
	clear(list)
	o.spare = list[:0]
}

// openClaimed opens h in the engine, which must assign it h's claimed ID,
// and attaches it as the owner's path does.
func (c *Conn) openClaimed(h *streamHandle, uni bool) error {
	if c.raw.EarlyDataRejected() && !c.earlyStreamsRecovered {
		return Err0RTTRejected
	}
	id, err := c.raw.OpenClaimedStream(uni, h.recv)
	if err != nil {
		return err
	}
	if id != h.id {
		return fmt.Errorf("quic: claimed stream %d, but the connection opened %d", h.id, id)
	}
	return c.attachStream(h, !uni, true)
}

// failClaimed ends a claimed stream the owner couldn't create, with err: its
// operations report it, as they would for a stream that failed just after
// opening.
func (h *streamHandle) failClaimed(err error) {
	if err == Err0RTTRejected {
		h.rejected.Store(true)
	}
	if h.cancelSend != nil {
		h.cancelSend(err)
	}
	if h.cancelReceive != nil {
		h.cancelReceive(err)
	}
	if h.recv != nil {
		h.recv.Cancel(err) // wakes and fails its reads
	}
}

// created reports whether the owner has created h, or failed to.
func (h *streamHandle) created() bool { return !h.claimPending.Load() }
