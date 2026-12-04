package transport

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

// fastBatchPair is batchTestPair on the path engine, with c's packet count
// short of the point its keys must be updated at and payload bytes queued
// on a stream, 12 packets' worth unless given.
func fastBatchPair(t *testing.T, short uint64, payload ...int) (c, peer *Conn, e *ServerEndpoint) {
	t.Helper()
	c, peer, e = batchTestPair(t, wire.Version1, true)
	openWindow(c)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	size := 12 * 1400
	if len(payload) != 0 {
		size = payload[0]
	}
	writeQueued(t, c, id, bytes.Repeat([]byte{7}, size), true)
	c.sealed[applicationSpace] = threshold(t, c) - short
	return c, peer, e
}

// decodeBatch has peer decode a batch's packets, segment bytes each but a
// shorter last one, and describes each: its number and its frames, the
// stream frames by stream, offset, length and FIN, and PADDING left out.
func decodeBatch(t *testing.T, peer *Conn, batch []byte, segment int, packets []batchPacket) []string {
	t.Helper()
	var out []string
	for i := 0; len(batch) != 0; i++ {
		n := min(segment, len(batch))
		out = append(out, fmt.Sprintf("%d:%s", packets[i].number, describeDatagram(t, peer, bytes.Clone(batch[:n]))))
		batch = batch[n:]
	}
	if len(out) != len(packets) {
		t.Fatal("batch of", len(packets), "packets split into", len(out))
	}
	return out
}

// describeDatagram describes a packet's frames. One sealed after a key
// update mid-batch must open with the peer's next keys (an update keeps the
// header protection key), and is marked as such, so the fast and full
// builds must agree on where the update fell as well as on its frames.
func describeDatagram(t *testing.T, peer *Conn, datagram []byte) string {
	t.Helper()
	h, err := wire.ParseHeader(datagram, len(peer.config.LocalCID))
	if err != nil {
		t.Fatal(err)
	}
	expected := peer.spaces[applicationSpace].received.Expected()
	prefix := ""
	_, plain, _, err := peer.readKeys(applicationSpace).Open(bytes.Clone(datagram), h.PNOffset, expected)
	if err != nil {
		prefix = " next keys:"
		if _, plain, _, err = peer.applicationKeys.next.Open(datagram, h.PNOffset, expected); err != nil {
			t.Fatal("packet opens with neither the current nor the next keys:", err)
		}
	}
	frames, _, err := parsePacketFrames(plain, wire.FrameContext{PacketType: wire.OneRTT})
	if err != nil {
		t.Fatal(err)
	}
	return prefix + describeFrames(frames)
}

func describeFrames(frames []wire.Frame) string {
	var b strings.Builder
	for _, f := range frames {
		switch f := f.(type) {
		case wire.PaddingFrame:
		case wire.StreamFrame:
			fmt.Fprintf(&b, " stream %d@%d+%d fin=%t", f.StreamID, f.Offset, len(f.Data), f.Fin)
		default:
			fmt.Fprintf(&b, " %T", f)
		}
	}
	return b.String()
}

// describeQueue describes what's left queued on a path, as describeFrames
// describes a packet.
func describeQueue(app *pathApplication) string {
	frames := make([]wire.Frame, 0, len(app.space.queue))
	for _, item := range app.space.queue {
		frames = append(frames, item.frame)
	}
	return describeFrames(frames)
}

// A batch that reaches 3/4 of the keys' limit updates them there, as the
// full chain's updateKeysBeforeLimit would before that packet: the fast
// path stops at the threshold rather than carrying the old keys past it.
func TestFastBatchUpdatesKeysAtThreshold(t *testing.T) {
	c, _, e := fastBatchPair(t, 4)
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
	packets          string // each packet's number and frames, decoded
	queued           string // the frames still queued
	phase, updated   bool
	sealed           uint64
	elicited, pinged bool
	bytes, inFlight  uint64
	statsPackets     uint64    // published statistics
	deadline         time.Time // the path's timer, armed
	appLimitedUntil  uint64    // marked again when the batch runs out of data
}

// compareFastAndFull builds the same batch twice, through the fast path and
// through the full chain, after the same setup, and requires the same
// outcome.
func compareFastAndFull(t *testing.T, short uint64, payload int, setup func(c *Conn)) {
	t.Helper()
	run := func(disable bool) batchOutcome {
		// Verification would run the skipped setup for every fast packet,
		// so the fast run wouldn't be the production fast path: turn it off
		// here, as the full run doesn't use it anyway.
		defer func(verify bool) { disableBatchFast, verifyBatchFast = false, verify }(verifyBatchFast)
		disableBatchFast, verifyBatchFast = disable, false
		c, peer, e := fastBatchPair(t, short, payload)
		setup(c)
		now := time.Unix(101, 0)
		first, batch, packets := openBatch(t, e, 64, now)
		app := c.batchPath()
		k := c.applicationKeys
		return batchOutcome{
			packets: strings.Join(decodeBatch(t, peer, batch, len(first.Data), packets), "\n"),
			queued:  describeQueue(app),
			phase:   k.phase, updated: k.updated, sealed: c.sealed[applicationSpace],
			elicited: !k.elicitedAt.IsZero(), pinged: c.pingQueued(),
			bytes: uint64(len(batch)), inFlight: app.sent.BytesInFlight,
			statsPackets: c.Statistics().PacketsSent, deadline: app.timer.Deadline(),
			appLimitedUntil: app.sent.AppLimitedUntil(),
		}
	}
	fast, full := run(false), run(true)
	if fast != full {
		t.Fatalf("fast batch %+v, full chain %+v", fast, full)
	}
}

// dryPayload is how much stream data fills exactly six packets of a batch,
// so its sixth is full-size and the builder is asked for a seventh with the
// queue empty: the case where a batch ends by running out of data.
func dryPayload(t *testing.T) int {
	t.Helper()
	c, peer, e := fastBatchPair(t, 1<<20)
	now := time.Unix(101, 0)
	first, batch, packets := openBatch(t, e, 64, now)
	total := 0
	for i, s := range decodeBatch(t, peer, batch, len(first.Data), packets)[:6] {
		var id, offset, n int
		var fin bool
		j := strings.Index(s, " stream ")
		if j < 0 {
			t.Fatal("packet", i, "carries no stream data:", s)
		}
		if _, err := fmt.Sscanf(s[j:], " stream %d@%d+%d fin=%t", &id, &offset, &n, &fin); err != nil {
			t.Fatal(err, s)
		}
		total += n
	}
	_ = c
	return total
}

// Fast and full batches agree packet for packet, frame for frame: with no
// threshold in reach, at an allowed key update, at a refused one, and when
// the queue runs dry on a full-size packet, which marks the path
// app-limited again. A refused update elicits no PING mid-batch: the
// batch's own data, queued on the path, gets the keys acknowledged
// (keepAlivePath skips a path with data queued).
func TestFastBatchMatchesFullChain(t *testing.T) {
	refused := func(c *Conn) {
		k := &c.applicationKeys
		k.updated, k.writeAcknowledged, k.awaitingRead = true, false, false
	}
	t.Run("plain", func(t *testing.T) { compareFastAndFull(t, 1<<20, 12*1400, func(*Conn) {}) })
	t.Run("update", func(t *testing.T) { compareFastAndFull(t, 4, 12*1400, func(*Conn) {}) })
	t.Run("refused", func(t *testing.T) { compareFastAndFull(t, 4, 12*1400, refused) })
	t.Run("dry", func(t *testing.T) { compareFastAndFull(t, 1<<20, dryPayload(t), func(*Conn) {}) })
}

// A batch takes the fast path only when nothing its packets skip could act.
// Each case starts from a connection that qualifies, changes one thing, and
// checks the decision openFastBatch makes as the batch opens. While a
// server's NEW_TOKEN is pending, or it isn't announced yet, every packet
// keeps the full chain and its per-packet syncAt, so a token issued once a
// packet frees queue room lands where it does without the fast path.
func TestFastBatchEligibility(t *testing.T) {
	codec, err := token.NewAddressTokens([32]byte{7}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	server := func(announced, issued bool) func(*Conn, *ServerEndpoint) {
		return func(c *Conn, e *ServerEndpoint) {
			c.config.Server, c.config.AddressTokens, c.addressTokenIssued = true, codec, issued
			if announced {
				e.announced[c] = true
			}
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*Conn, *ServerEndpoint)
		fast   bool
	}{
		{"qualifies", func(*Conn, *ServerEndpoint) {}, true},
		{"server, token issued", server(true, true), true},
		{"server, NEW_TOKEN pending", server(true, false), false},
		{"server, not announced", server(false, true), false},
		{"peer ID reserved for a migration", func(c *Conn, _ *ServerEndpoint) { c.multipath.paths[0].peer.reserved = true }, false},
		{"local migration under way", func(c *Conn, _ *ServerEndpoint) { c.batchPath().localMigrations = []*migrationCandidate{{}} }, false},
		{"forward-publication handoff", func(_ *Conn, e *ServerEndpoint) { e.router.handoff = &packetHandoff{} }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, e := fastBatchPair(t, 1<<20)
			if e.announced == nil {
				e.announced = make(map[*Conn]bool)
			}
			tc.change(c, e)
			c.batch = batchConstraint{open: true}
			e.openFastBatch(c)
			fast := c.batch.fast
			c.batch = batchConstraint{}
			e.router.handoff = nil
			if fast != tc.fast {
				t.Fatal("fast path", fast, "want", tc.fast)
			}
		})
	}
	// Once fast, a packet at 3/4 of the keys' limit leaves it.
	c, _, e := fastBatchPair(t, 1)
	c.batch = batchConstraint{open: true}
	e.openFastBatch(c)
	defer func() { c.batch = batchConstraint{} }()
	if !c.batch.fast || !c.batchFastStill() {
		t.Fatal("setup: one packet below the threshold should be fast")
	}
	c.sealed[applicationSpace]++
	if c.batchFastStill() {
		t.Fatal("still fast at the key-update threshold")
	}
}
