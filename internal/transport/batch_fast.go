package transport

import (
	"time"
)

// A batch's further packets can't change most of what building a packet
// checks first: the connection's paths, migration state, routing and the
// endpoint's view of it are only changed by input and commands, and none
// arrives while the owner builds a batch. So once a batch opens on a
// single-path connection with nothing pending that a lone packet's chain
// would act on, its further packets go straight to the path's packet builder,
// which keeps every check a packet can change: congestion, pacing,
// amplification, both ledgers' capacity, ECN marking and the queue. Timer
// arming, statistics and the endpoint sync run once when the batch closes
// (docs/BATCH_BUILD.md, Phase 1).

// verifyBatchFast makes every fast packet run the setup it skipped as well,
// and panic if that setup would have changed anything; tests set it.
var verifyBatchFast bool

// disableBatchFast turns the fast path off, so tests can compare a batch
// built with it against one built through the full chain.
var disableBatchFast bool

// openFastBatch decides, as a batch opens, whether its further packets may
// take the fast path.
func (e *ServerEndpoint) openFastBatch(c *Conn) {
	if disableBatchFast || c.multipath == nil || e.networks[c] == nil || e.router.handoff != nil || len(e.foreignWriters[c]) != 0 {
		return
	}
	state, ok := c.multipath.only()
	if !ok || state.application == nil || state.application != c.batchPath() || c.multipath.abandoned[0] != nil {
		return
	}
	app := state.application
	// Migration: a local or peer candidate has probes to send, and a peer
	// ID ever reserved for one may have RETIREs waiting for queue room.
	if app.network == nil || app.migrating() || state.peer.reserved {
		return
	}
	// The endpoint sync announces a new server connection and retries a
	// NEW_TOKEN refused for queue room; either keeps the per-packet sync.
	if c.config.Server && (!e.announced[c] || (!c.addressTokenIssued && c.config.AddressTokens != nil)) {
		return
	}
	keys := c.writeKeys(applicationSpace)
	if keys == nil || state.local == nil {
		return
	}
	f := &c.batch
	f.fast, f.fastState, f.fastKeys = true, state, keys
	f.fastLocal, f.fastHighest, f.fastActive = state.local, state.local.highest, len(state.local.active)
}

// batchFastStill reports whether the next packet may still take the fast
// path: the keys are unchanged and below the point updateKeysBeforeLimit
// acts at, and no connection ID has been issued or retired since the batch
// opened, so the router has nothing new to hold.
func (c *Conn) batchFastStill() bool {
	f := &c.batch
	if c.err != nil || c.closed || c.pendingWrite != nil || c.writeKeys(applicationSpace) != f.fastKeys {
		return false
	}
	limit, _ := f.fastKeys.UsageLimits()
	if c.sealed[applicationSpace] >= limit-limit/4 {
		return false
	}
	local := f.fastState.local
	return local == f.fastLocal && local.highest == f.fastHighest && len(local.active) == f.fastActive
}

// nextFastBatchPacket builds a fast packet: as nextBoundMultipathPacket's
// single-path case, without the setup batchFastStill and openFastBatch
// cover.
func (e *ServerEndpoint) nextFastBatchPacket(c *Conn, app *pathApplication, now time.Time, storage []byte) ([]byte, error) {
	if verifyBatchFast {
		e.verifySkippedSetup(c, now)
	}
	c.batch.fastSent = true
	c.sealStorage = storage
	data, err := c.nextPacketOnPath(0, now)
	c.sealStorage = nil
	if err == nil && data == nil {
		c.noteMultipathSendIdle()
	}
	if err != nil || c.err != nil || c.closed {
		// Failure: sync now, as the full chain would after this packet.
		c.batch.fastSent = false
		e.closeFastSetup(c, app, now)
		if syncErr := e.syncAt(c, now); syncErr != nil {
			return nil, syncErr
		}
	}
	return data, err
}

// closeFastBatch runs what the batch's fast packets skipped: the path's
// timer, statistics and the endpoint sync, once, after the last of them.
func (e *ServerEndpoint) closeFastBatch(c *Conn, now time.Time) error {
	if !c.batch.fastSent {
		return nil
	}
	c.batch.fastSent = false
	e.closeFastSetup(c, c.batch.fastState.application, now)
	return e.syncAt(c, now)
}

func (e *ServerEndpoint) closeFastSetup(c *Conn, app *pathApplication, now time.Time) {
	state := c.batch.fastState
	peer := state.peer.active[state.peer.current]
	maxDelay := time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
	app.arm(now, maxDelay, !app.budget.CanSend(1+len(peer.cid)+4+16+1))
	c.publishStatistics()
}

// verifySkippedSetup runs the setup a fast packet skips and panics if any of
// it changes anything: a gate that would act (a key update, a probe, a
// RETIRE, a route or a token) means the fast path's conditions are wrong.
func (e *ServerEndpoint) verifySkippedSetup(c *Conn, now time.Time) {
	state := c.batch.fastState
	app := state.application
	queued, keys := len(app.space.queue), c.writeKeys(applicationSpace)
	revision := e.router.entries[c].revision
	issued := c.addressTokenIssued
	if err := c.updateKeysBeforeLimit(now); err != nil {
		panic("quic: fast batch skipped a key-limit failure: " + err.Error())
	}
	if err := c.prepareBoundPath(0, state); err != nil {
		panic("quic: fast batch skipped a path binding failure")
	}
	if raw, _, err := c.nextBoundProbe(0, state, now); raw != nil || err != nil {
		panic("quic: fast batch skipped a migration probe")
	}
	e.refreshForwardPublication(c)
	if err := e.router.Sync(c); err != nil {
		panic("quic: fast batch skipped a routing failure: " + err.Error())
	}
	if err := e.syncAt(c, now); err != nil {
		panic("quic: fast batch skipped a sync failure: " + err.Error())
	}
	if len(app.space.queue) != queued || c.writeKeys(applicationSpace) != keys || e.router.entries[c].revision != revision || c.addressTokenIssued != issued {
		panic("quic: setup a fast batch skipped would have changed the connection")
	}
}
