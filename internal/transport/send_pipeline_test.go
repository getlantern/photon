package transport

import (
	"bytes"
	"errors"
	"net/netip"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// fakeWrites stands in for a socket: it records what a writer writes, and
// fail decides each write's result.
type fakeWrites struct {
	mu     sync.Mutex
	writes []fakeWrite
	fail   func(n int, w fakeWrite) error
	during func(n int) // runs as write n is made, outside the writer's lock
}

type fakeWrite struct {
	data    []byte
	segment int
	marking recovery.ECNMark
}

func (f *fakeWrites) writer() *socketWriter {
	w := newSocketWriter(nil, make(chan struct{}, 1))
	w.writeFn = func(data []byte, segment int, _ netip.AddrPort, marking recovery.ECNMark) error {
		f.mu.Lock()
		n := len(f.writes)
		write := fakeWrite{append([]byte(nil), data...), segment, marking}
		f.writes = append(f.writes, write)
		f.mu.Unlock()
		if f.during != nil {
			f.during(n)
		}
		if f.fail != nil {
			return f.fail(n, write)
		}
		return nil
	}
	return w
}

func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func (w *socketWriter) isRunning() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.running
}

// A writer writes entries in the order queued, posts a final result for
// each, exits when idle, starts again for a later entry, and stops on
// demand.
func TestSocketWriterOrderAndLifecycle(t *testing.T) {
	var fake fakeWrites
	w := fake.writer()
	for i := range 3 {
		w.enqueue(&writeEntry{data: []byte{byte(i)}, segment: 1})
	}
	waitFor(t, "three writes", func() bool { return w.pending.Load() == 0 })
	for i, write := range fake.writes {
		if write.data[0] != byte(i) {
			t.Fatal("written out of order:", fake.writes)
		}
	}
	if got := w.take(nil); len(got) != 3 || !got[2].final {
		t.Fatal("completions", got)
	}
	waitFor(t, "the idle exit", func() bool { return !w.isRunning() })
	w.enqueue(&writeEntry{data: []byte{9}, segment: 1})
	waitFor(t, "a write after the idle exit", func() bool { return w.pending.Load() == 0 })
	if len(fake.writes) != 4 {
		t.Fatal("the write after the idle exit was stranded")
	}
	unwritten, exited := w.stop()
	<-exited
	if len(unwritten) != 0 || w.enqueue(&writeEntry{data: []byte{1}, segment: 1}) {
		t.Fatal("a stopped writer took an entry")
	}
}

// A rejected ECN marking is posted before the batch is written again
// unmarked, so the owner settles it before any ACK of the retry arrives.
func TestSocketWriterPostsECNRejectionFirst(t *testing.T) {
	if !unsupportedECNError(syscall.EINVAL) {
		t.Skip("no ECN rejection on this platform")
	}
	var fake fakeWrites
	w := fake.writer()
	postedAtRetry := -1
	fake.fail = func(n int, write fakeWrite) error {
		if write.marking != recovery.NotECT {
			return syscall.EINVAL
		}
		return nil
	}
	fake.during = func(n int) {
		if n == 1 {
			w.mu.Lock()
			postedAtRetry = len(w.completions)
			w.mu.Unlock()
		}
	}
	w.enqueue(&writeEntry{data: make([]byte, 30), segment: 10, marking: recovery.ECT0})
	waitFor(t, "the retry", func() bool { return w.pending.Load() == 0 })
	if postedAtRetry != 1 {
		t.Fatal("completions posted before the retry:", postedAtRetry)
	}
	got := w.take(nil)
	if len(got) != 2 || !got[0].ecnRejected || !got[1].final || got[1].err != nil || fake.writes[1].marking != recovery.NotECT {
		t.Fatal("completions", got, "writes", fake.writes)
	}
}

// Writes to a device that can't segment go one datagram at a time, and GSO
// is reported off for the socket.
func TestSocketWriterFallsBackToDatagrams(t *testing.T) {
	if !gsoUnsupportedError(syscall.EIO) {
		t.Skip("no GSO here")
	}
	var fake fakeWrites
	w := fake.writer()
	fake.fail = func(n int, write fakeWrite) error {
		if write.segment < len(write.data) {
			return syscall.EIO
		}
		return nil
	}
	w.enqueue(&writeEntry{data: bytes.Repeat([]byte{1}, 25), segment: 10})
	waitFor(t, "the datagrams", func() bool { return w.pending.Load() == 0 })
	got := w.take(nil)
	if len(fake.writes) != 4 || len(got) != 1 || !got[0].gsoOff || got[0].err != nil || w.segmentable.Load() {
		t.Fatal("writes", len(fake.writes), "completions", got)
	}
}

// pipelineTestServer is just enough of an owner to settle results.
func pipelineTestServer(e *ServerEndpoint) *UDPServer { return &UDPServer{endpoint: e} }

// queuedBatch builds a batch on c and describes it as a queued write.
func queuedBatch(t *testing.T, c *Conn, e *ServerEndpoint, now time.Time) *writeEntry {
	t.Helper()
	first, batch, packets := openBatch(t, e, 4, now)
	entry := newWriteEntry(c, nil, batch, len(first.Data), first, append([]batchPacket(nil), packets...))
	c.queuedWrites++
	return entry
}

// An EMSGSIZE that comes back after newer packets were built cancels the
// batch, requeues its data and drops the path to the minimum size, and the
// newer packets stand. A second failure of the old size, already queued, is
// stale: it's cancelled too, but the fallback isn't repeated and the
// connection stays.
func TestSettleLateEMSGSIZE(t *testing.T) {
	for _, owned := range []bool{false, true} {
		t.Run(map[bool]string{false: "base", true: "path"}[owned], func(t *testing.T) {
			c, _, e := batchTestPair(t, wire.Version1, owned)
			openWindow(c)
			id, err := c.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			writeQueued(t, c, id, bytes.Repeat([]byte{7}, 20*1400), false)
			now := time.Unix(101, 0)
			one := queuedBatch(t, c, e, now)
			two := queuedBatch(t, c, e, now)
			if out, err := e.NextDatagram(now); err != nil || out == nil {
				t.Fatal("no newer packet", err)
			}
			space, sent := batchSpace(c)
			newest := space.nextPN - 1
			s := pipelineTestServer(e)
			if !s.settleWrite(writeCompletion{entry: one, err: syscall.EMSGSIZE, final: true}, now) || c.closed || !mtuFellBack(c) {
				t.Fatal("first failure: closed", c.closed, "fell back", mtuFellBack(c))
			}
			// What a repeated fallback would move: when it happened.
			fellBackAt := func() time.Time {
				if app := c.batchPath(); app != nil {
					return app.mtuRaiseDeadline()
				}
				return c.baseMTUFallbackAt
			}
			before := fellBackAt()
			// Later, so a restarted validation would show in its deadline.
			s.settleWrite(writeCompletion{entry: two, err: syscall.EMSGSIZE, final: true}, now.Add(10*time.Millisecond))
			if c.closed || !fellBackAt().Equal(before) {
				t.Fatal("a stale failure closed the connection or repeated the fallback:", before, fellBackAt())
			}
			for _, entry := range []*writeEntry{one, two} {
				for _, p := range entry.packets {
					if _, err := sent.OnACK(recovery.Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: p.number, Largest: p.number}}}, now, 0, 0, true); !errors.Is(err, recovery.ErrACK) {
						t.Fatal("cancelled packet", p.number, "acknowledged:", err)
					}
				}
			}
			for _, entry := range []*writeEntry{one, two} {
				for _, p := range entry.packets {
					if p.item != nil && !p.item.queued {
						t.Fatal("cancelled packet", p.number, "had its data dropped, not requeued")
					}
				}
			}
			if _, err := sent.OnACK(recovery.Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: newest, Largest: newest}}}, now, 0, 0, true); err != nil {
				t.Fatal("the newer packet was disturbed:", err)
			}
		})
	}
}

// An ECN rejection settled on the network it was sent on withdraws the
// batch's markings and fails ECN on the path; one that comes back after a
// migration withdraws the markings but leaves the new network's ECN alone.
func TestSettleLateECNRejection(t *testing.T) {
	for _, migrated := range []bool{false, true} {
		t.Run(map[bool]string{false: "same network", true: "after a migration"}[migrated], func(t *testing.T) {
			c, _, e := batchTestPair(t, wire.Version1, true)
			openWindow(c)
			c.config.enableECN = true
			app := c.batchPath()
			app.sent.EnableECN()
			id, err := c.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			writeQueued(t, c, id, bytes.Repeat([]byte{7}, 8*1400), false)
			now := time.Unix(101, 0)
			entry := queuedBatch(t, c, e, now)
			if entry.marking != recovery.ECT0 {
				t.Fatal("batch not marked")
			}
			if migrated {
				moved := *app.network
				app.network = &moved
			}
			state := app.sent.ECNState()
			pipelineTestServer(e).settleWrite(writeCompletion{entry: entry, ecnRejected: true}, now)
			if marked := app.sent.ECNSent(recovery.Application); marked != [2]uint64{} {
				t.Fatal("the batch's markings are still counted", marked)
			}
			if failed := app.sent.ECNState() == recovery.ECNFailed; failed == migrated || (migrated && app.sent.ECNState() != state) {
				t.Fatal("path ECN state", app.sent.ECNState())
			}
		})
	}
}

// A result for a write built against recovery the path no longer uses is
// discarded: its packets went with that recovery.
func TestSettleDiscardsResultsForReplacedRecovery(t *testing.T) {
	c, _, e := batchTestPair(t, wire.Version1, true)
	openWindow(c)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, bytes.Repeat([]byte{7}, 8*1400), false)
	now := time.Unix(101, 0)
	entry := queuedBatch(t, c, e, now)
	entry.sent, _ = recovery.NewSent(64) // as if the path's recovery had been replaced
	if pipelineTestServer(e).settleWrite(writeCompletion{entry: entry, err: syscall.EMSGSIZE, final: true}, now) || c.closed || mtuFellBack(c) {
		t.Fatal("a result for replaced recovery was applied")
	}
}

// A connection with writes queued holds a due probe, and with it its other
// packets, until they settle (the drain barrier); then the probe goes.
func TestQueuedWritesHoldProbes(t *testing.T) {
	for _, owned := range []bool{false, true} {
		t.Run(map[bool]string{false: "base", true: "path"}[owned], func(t *testing.T) {
			c, _, e := batchTestPair(t, wire.Version1, owned)
			id, err := c.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			writeQueued(t, c, id, bytes.Repeat([]byte{7}, 4000), false)
			challenge := &wire.PathChallengeFrame{Data: [8]byte{3}}
			pending := func() bool { return c.baseMTUChallenge != nil }
			if app := c.batchPath(); app != nil {
				app.mtuChallenge = challenge
				pending = func() bool { return app.mtuChallenge != nil }
			} else {
				c.baseMTUChallenge = challenge
			}
			now := time.Unix(101, 0)
			c.queuedWrites = 1
			if out, err := e.NextDatagram(now); err != nil || out != nil {
				t.Fatal("built with a probe held:", err)
			}
			c.queuedWrites = 0
			out, err := e.NextDatagram(now)
			if err != nil || out == nil || pending() {
				t.Fatal("the probe didn't go once the writes settled", err)
			}
		})
	}
}

// The scheduler passes over a connection whose next packet would have to
// queue on a full writer, and takes it again once there's room.
func TestFullWriterHoldsItsConnection(t *testing.T) {
	c, _, e := batchTestPair(t, wire.Version1)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, bytes.Repeat([]byte{7}, 4000), false)
	w := newSocketWriter(nil, make(chan struct{}, 1))
	c.queuedWrites, c.writeQueue = 1, w
	w.pending.Store(writeQueueDepth)
	now := time.Unix(101, 0)
	if out, err := e.NextDatagram(now); err != nil || out != nil {
		t.Fatal("built for a full writer:", err)
	}
	w.pending.Store(writeQueueDepth - 1)
	if out, err := e.NextDatagram(now); err != nil || out == nil {
		t.Fatal("not built once the writer had room", err)
	}
}
