package transport

import (
	"bytes"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// fastBatchPair is batchTestPair on the path engine, with c's packet count
// a few short of the point its keys must be updated at, and enough data
// queued for a batch to cross it.
func fastBatchPair(t *testing.T, short uint64) (*Conn, *ServerEndpoint) {
	t.Helper()
	c, _, e := batchTestPair(t, wire.Version1, true)
	openWindow(c)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, bytes.Repeat([]byte{7}, 12*1400), true)
	c.sealed[applicationSpace] = threshold(t, c) - short
	return c, e
}

// A batch that reaches 3/4 of the keys' limit updates them there, as the
// full chain's updateKeysBeforeLimit would before that packet: the fast
// path stops at the threshold rather than carrying the old keys past it.
func TestFastBatchUpdatesKeysAtThreshold(t *testing.T) {
	c, e := fastBatchPair(t, 4)
	phase := c.applicationKeys.phase
	_, _, packets := openBatch(t, e, 64, time.Unix(101, 0))
	if len(packets) < 6 {
		t.Fatal("batch too short to reach the threshold:", len(packets))
	}
	if c.applicationKeys.phase == phase {
		t.Fatal("batch crossed the key-update threshold without updating the keys; sealed", c.sealed[applicationSpace], "threshold", threshold(t, c))
	}
}

// batchOutcome is what a batch leaves behind that the fast path must not
// change: the packets and their numbers, the keys' state, the packet count,
// any PING it elicited and what's still queued.
type batchOutcome struct {
	packets, queued  int
	first, last      uint64
	phase, updated   bool
	sealed           uint64
	elicited, pinged bool
	bytes, inFlight  uint64
	statsPackets     uint64    // published statistics
	deadline         time.Time // the path's timer, armed
	appLimited       bool      // marked when the batch runs out of data
}

// compareFastAndFull builds the same batch twice, through the fast path and
// through the full chain, after the same setup, and requires the same
// outcome.
func compareFastAndFull(t *testing.T, short uint64, setup func(c *Conn)) {
	t.Helper()
	run := func(disable bool) batchOutcome {
		// Verification would run the skipped setup for every fast packet,
		// so the fast run wouldn't be the production fast path: turn it off
		// here, as the full run doesn't use it anyway.
		disableBatchFast, verifyBatchFast = disable, false
		defer func() { disableBatchFast, verifyBatchFast = false, true }()
		c, e := fastBatchPair(t, short)
		setup(c)
		_, batch, packets := openBatch(t, e, 64, time.Unix(101, 0))
		app := c.batchPath()
		k := c.applicationKeys
		return batchOutcome{
			packets: len(packets), queued: len(app.space.queue),
			first: packets[0].number, last: packets[len(packets)-1].number,
			phase: k.phase, updated: k.updated, sealed: c.sealed[applicationSpace],
			elicited: !k.elicitedAt.IsZero(), pinged: c.pingQueued(),
			bytes: uint64(len(batch)), inFlight: app.sent.BytesInFlight,
			statsPackets: c.Statistics().PacketsSent, deadline: app.timer.Deadline(),
			appLimited: app.sent.AppLimited(),
		}
	}
	fast, full := run(false), run(true)
	if fast != full {
		t.Fatalf("fast batch %+v, full chain %+v", fast, full)
	}
}

// Fast and full batches agree with no threshold in reach, at an allowed key
// update and at a refused one. A refused update elicits no PING mid-batch:
// the batch's own data, queued on the path, gets the keys acknowledged
// (keepAlivePath skips a path with data queued).
func TestFastBatchMatchesFullChain(t *testing.T) {
	refused := func(c *Conn) {
		k := &c.applicationKeys
		k.updated, k.writeAcknowledged, k.awaitingRead = true, false, false
	}
	t.Run("plain", func(t *testing.T) { compareFastAndFull(t, 1<<20, func(*Conn) {}) })
	t.Run("update", func(t *testing.T) { compareFastAndFull(t, 4, func(*Conn) {}) })
	t.Run("refused", func(t *testing.T) { compareFastAndFull(t, 4, refused) })
}
