package transport

import "github.com/getlantern/photon/internal/stream"

// Opening a stream without a round trip (docs/WAKEUPS.md, phase C): the owner
// publishes, for each direction, how many local streams the application may
// open in all, and the application claims IDs below it itself. The owner
// creates each claimed stream (OpenStream) before it runs anything else for
// the connection (SetPrepare).

// OpenableStreams reports how many local streams of the direction may be
// opened in all, counting those already open: the peer's limit once the
// handshake is complete, or zero while opening must go through the owner
// (before completion, after rejected early data, after the connection ends).
// Safe from any goroutine.
func (c *Conn) OpenableStreams(uni bool) uint64 { return c.openable[direction(uni)].Load() }

// LocalStreamID is the ID of the nth local stream of the direction, counting
// from zero. Safe from any goroutine.
func (c *Conn) LocalStreamID(uni bool, n uint64) uint64 {
	id := n*4 + uint64(direction(uni))*2
	if c.config.Server {
		id++
	}
	return id
}

// publishOpenable republishes OpenableStreams. The owner calls it wherever the
// peer's limits, the handshake's completion, early-data rejection or the
// connection's end can change it.
func (c *Conn) publishOpenable() {
	// What NewClaimedReceive reads, before the allowance that lets a claim
	// read it.
	c.claimFlow.Store(c.streams.receive)
	c.claimWindow.Store(c.config.Parameters.InitialMaxStreamDataBidiLocal)
	for _, uni := range [2]bool{false, true} {
		limit := uint64(0)
		if c.complete && !c.earlyRejected && c.check() == nil {
			limit = c.streams.ids.SendLimit(uni)
		}
		c.openable[direction(uni)].Store(limit)
	}
}

// NewClaimedReceive builds the receive state of a local bidirectional stream
// the application claims, for OpenClaimedStream to adopt: its reads can wait
// on it before the owner creates the stream, which then doesn't wake them.
// Safe from any goroutine once OpenableStreams has allowed the claim.
func (c *Conn) NewClaimedReceive() *stream.Receive {
	limit := c.claimWindow.Load()
	r, err := stream.NewReceive(c.claimFlow.Load(), max(1, int(limit)), limit)
	if err != nil {
		return nil
	}
	r.SetNudge(creditNudgeAt(limit, limit))
	return r
}

// SetPrepare registers f to run on the owner before each command or wait
// keyed to c: there the application's claimed streams are created. The
// drain, which can find bytes staged on a stream claimed at any point in the
// turn, creates them itself. Call it on the owner.
func (c *Conn) SetPrepare(f func()) { c.prepare = f }

// RunPrepare runs the prepare hook (SetPrepare) now, on the owner: every
// caller goes through here, so a failure inside the hook can't run it again
// (fail runs it first) while it holds its locks.
func (c *Conn) RunPrepare() { c.runPrepare() }

func (c *Conn) runPrepare() {
	if c != nil && c.prepare != nil && !c.inPrepare {
		c.inPrepare = true
		defer func() { c.inPrepare = false }()
		c.prepare()
	}
}

func direction(uni bool) int {
	if uni {
		return 1
	}
	return 0
}
