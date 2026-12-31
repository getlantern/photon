package transport

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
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

// finals collects w's completions until n final ones have been posted: the
// writer lowers its pending count before it posts, so pending alone can
// reach zero first.
func finals(t *testing.T, w *socketWriter, n int) []writeCompletion {
	t.Helper()
	var got []writeCompletion
	deadline := time.Now().Add(5 * time.Second)
	for {
		got = w.take(got)
		final := 0
		for _, c := range got {
			if c.final {
				final++
			}
		}
		if final >= n {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for", n, "final completions; have", final)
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
	got := finals(t, w, 3)
	for i, write := range fake.writes {
		if write.data[0] != byte(i) {
			t.Fatal("written out of order:", fake.writes)
		}
	}
	if len(got) != 3 || !got[2].final {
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
	observed := make(chan struct{})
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
			close(observed)
		}
	}
	w.enqueue(&writeEntry{data: make([]byte, 30), segment: 10, marking: recovery.ECT0})
	// Consume nothing until the retry has seen what was posted before it.
	select {
	case <-observed:
	case <-time.After(5 * time.Second):
		t.Fatal("the retry never ran")
	}
	got := finals(t, w, 1)
	if postedAtRetry != 1 {
		t.Fatal("completions posted before the retry:", postedAtRetry)
	}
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
	got := finals(t, w, 1)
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
	entry := newWriteEntry(c, nil, batch, len(first.Data), first, packetSource{}, append([]batchPacket(nil), packets...))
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

// An enqueue racing the writer's idle exit is never stranded, whichever
// side wins: each entry is written before the next is queued, so a later
// enqueue can't rescue one by starting a new writer.
func TestSocketWriterIdleExitRacesEnqueue(t *testing.T) {
	var fake fakeWrites
	w := fake.writer()
	w.idle = 20 * time.Microsecond
	r := rand.New(rand.NewPCG(3, 4))
	const n = 2000
	for i := range n {
		w.enqueue(&writeEntry{data: []byte{byte(i), byte(i >> 8)}, segment: 2})
		if d := r.IntN(40); d > 0 {
			time.Sleep(time.Duration(d) * time.Microsecond)
		}
		deadline := time.Now().Add(time.Second)
		for w.pending.Load() != 0 {
			if time.Now().After(deadline) {
				t.Fatal("entry stranded:", i)
			}
			time.Sleep(10 * time.Microsecond)
		}
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.writes) != n {
		t.Fatal("entries stranded:", n-len(fake.writes))
	}
	for i, write := range fake.writes {
		if int(write.data[0])|int(write.data[1])<<8 != i {
			t.Fatal("written out of order at", i)
		}
	}
}

// An orderly close's flush returns once everything queued has been
// written, and no later than its deadline if a write hangs.
func TestSocketWriterFlush(t *testing.T) {
	var fake fakeWrites
	release := make(chan struct{})
	fake.during = func(n int) {
		if n == 0 {
			<-release
		}
	}
	w := fake.writer()
	for i := range 3 {
		w.enqueue(&writeEntry{data: []byte{byte(i)}, segment: 1})
	}
	flushed := make(chan struct{})
	go func() { w.flush(time.Now().Add(time.Minute)); close(flushed) }()
	select {
	case <-flushed:
		t.Fatal("flush returned with writes outstanding")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case <-flushed:
	case <-time.After(5 * time.Second):
		t.Fatal("flush didn't return once the writes were done")
	}
	if len(fake.writes) != 3 {
		t.Fatal("flushed with", len(fake.writes), "of 3 written")
	}

	hung := make(chan struct{})
	defer close(hung)
	fake.during = func(int) { <-hung }
	w.enqueue(&writeEntry{data: []byte{9}, segment: 1})
	start := time.Now()
	w.flush(start.Add(30 * time.Millisecond))
	if waited := time.Since(start); waited < 25*time.Millisecond || waited > 2*time.Second {
		t.Fatal("flush past its deadline returned after", waited)
	}
}

// Stopping returns what was never written for the owner to release, lets
// the write in progress finish, and the writer then exits.
func TestSocketWriterStopReturnsUnwritten(t *testing.T) {
	var fake fakeWrites
	entered, release := make(chan struct{}), make(chan struct{})
	fake.during = func(n int) {
		if n == 0 {
			close(entered)
			<-release
		}
	}
	w := fake.writer()
	for i := range 3 {
		w.enqueue(&writeEntry{data: []byte{byte(i)}, segment: 1})
	}
	<-entered
	unwritten, exited := w.stop()
	if len(unwritten) != 2 || unwritten[0].data[0] != 1 || unwritten[1].data[0] != 2 {
		t.Fatal("unwritten entries", len(unwritten))
	}
	close(release)
	select {
	case <-exited:
	case <-time.After(5 * time.Second):
		t.Fatal("the writer didn't exit after its last write")
	}
	if w.pending.Load() != 0 || len(fake.writes) != 1 {
		t.Fatal("after stopping: pending", w.pending.Load(), "written", len(fake.writes))
	}
	if got := w.take(nil); len(got) != 1 || !got[0].final {
		t.Fatal("the write in progress posted no result", got)
	}
}

// A single packet of a connection with writes queued on its socket queues
// behind them; with none queued, or on another socket, it's written inline.
func TestQueueSingleKeepsTheConnectionsOrder(t *testing.T) {
	c, _, e := batchTestPair(t, wire.Version1)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, bytes.Repeat([]byte{7}, 4000), false)
	listen := func() *net.UDPConn {
		u, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { u.Close() })
		return u
	}
	socket, other := listen(), listen()
	s := &UDPServer{endpoint: e, socket: socket, packetConn: socket}
	var fake fakeWrites
	release := make(chan struct{})
	fake.during = func(int) { <-release }
	w := s.writerFor(socket)
	w.writeFn = fake.writer().writeFn
	now := time.Unix(101, 0)
	out, err := e.NextDatagram(now)
	if err != nil || out == nil {
		t.Fatal("nothing to send", err)
	}
	if s.queueSingle(out) {
		t.Fatal("queued with nothing ahead of it")
	}
	if !s.queueWrite(w, &writeEntry{data: []byte{1}, segment: 1, conn: c}) {
		t.Fatal("the batch wasn't queued")
	}
	if !s.queueSingle(out) || c.queuedWrites != 2 {
		t.Fatal("not queued behind the connection's batch", c.queuedWrites)
	}
	s.socket, s.packetConn = other, other
	if s.queueSingle(out) {
		t.Fatal("queued behind writes on another socket")
	}
	close(release)
	waitFor(t, "both writes", func() bool { return w.pending.Load() == 0 })
	if len(fake.writes) != 2 || fake.writes[0].data[0] != 1 || !bytes.Equal(fake.writes[1].data, out.Data) {
		t.Fatal("not written in the connection's order")
	}
	w.stop()
}

// A failure after some of an entry's datagrams were written is reported as
// partial; one before any was written is not.
func TestSocketWriterReportsPartialWrites(t *testing.T) {
	for _, failAt := range []int{0, 1} {
		var fake fakeWrites
		fake.fail = func(n int, _ fakeWrite) error {
			if n == failAt {
				return syscall.EMSGSIZE
			}
			return nil
		}
		w := fake.writer()
		w.segmentable.Store(false) // one datagram at a time
		w.enqueue(&writeEntry{data: make([]byte, 30), segment: 10})
		got := finals(t, w, 1)
		if last := got[len(got)-1]; last.err == nil || last.partial != (failAt > 0) {
			t.Fatal("failing at datagram", failAt, ": err", last.err, "partial", last.partial)
		}
		w.stop()
	}
}

// A partial failure removes the connection, as a synchronous write failing
// partway does: the datagrams already sent can't be cancelled. A network that
// is gone is the exception (TestConnectionOutlastsItsNetwork).
func TestSettlePartialWriteRemovesConnection(t *testing.T) {
	c, _, e := batchTestPair(t, wire.Version1)
	openWindow(c)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, bytes.Repeat([]byte{7}, 20*1400), false)
	now := time.Unix(101, 0)
	entry := queuedBatch(t, c, e, now)
	if !pipelineTestServer(e).settleWrite(writeCompletion{entry: entry, err: syscall.EMSGSIZE, partial: true, final: true}, now) || !c.closed {
		t.Fatal("a partial write didn't remove the connection")
	}
}

// A batch cut short on a socket its path has left, which closes once it has,
// says nothing about where the path went: the connection carries on there.
func TestSettlePartialWriteOnSocketLeft(t *testing.T) {
	for _, tc := range []struct {
		moved bool
		cause error
	}{{false, net.ErrClosed}, {true, net.ErrClosed}, {true, syscall.EMSGSIZE}} {
		moved := tc.moved
		t.Run(fmt.Sprintf("moved=%t/%v", moved, tc.cause), func(t *testing.T) {
			c, _, e := batchTestPair(t, wire.Version1, true)
			openWindow(c)
			id, err := c.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			writeQueued(t, c, id, bytes.Repeat([]byte{7}, 20*1400), false)
			now := time.Unix(101, 0)
			entry := queuedBatch(t, c, e, now)
			if moved {
				app := c.batchPath()
				next := pathTuple{netip.MustParseAddrPort("192.0.2.77:7777"), app.network.remote}
				delete(e.locals, app.network.local)
				e.locals[next.local] = true
				app.resetMigrationRecovery()
				app.network = &next
			}
			pipelineTestServer(e).settleWrite(writeCompletion{entry: entry, err: tc.cause, partial: true, final: true}, now)
			c.queuedWrites--
			if c.closed == moved {
				t.Fatal("closed:", c.closed)
			}
			if !moved {
				return
			}
			// The part that went may yet be acknowledged.
			if _, err := c.batchPath().sent.OnACK(recovery.Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: entry.first, Largest: entry.first}}}, now, 0, 0, true); err != nil {
				t.Fatal("acknowledging what was sent:", err)
			}
			if out, err := e.NextDatagram(now); err != nil || out == nil || out.Local != c.batchPath().network.local {
				t.Fatal("nothing sent from the new address", out, err)
			}
		})
	}
}

// A search probe falling due while writes are queued holds the connection's
// ordinary data as well: otherwise new batches would keep the queue full
// and the probe waiting. Once the writes settle, the probe goes.
func TestDueMTUProbeHoldsDataBehindQueuedWrites(t *testing.T) {
	c, _, e := batchTestPair(t, wire.Version1, true)
	app := c.batchPath()
	if app == nil {
		t.Fatal("no path engine path")
	}
	search, err := newMTUSearch(1500)
	if err != nil {
		t.Fatal(err)
	}
	app.mtu = &search // a fresh search, with a probe to send
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, bytes.Repeat([]byte{7}, 4000), false)
	now := time.Unix(101, 0)
	app.mtuNextProbe = now.Add(-time.Millisecond)
	size, ok := app.mtu.next()
	if !ok {
		t.Fatal("the search has nothing to probe")
	}
	c.queuedWrites = 1
	if out, err := e.NextDatagram(now); err != nil || out != nil {
		t.Fatal("data built while a due probe was held:", err)
	}
	c.queuedWrites = 0
	out, err := e.NextDatagram(now)
	if err != nil || out == nil || len(out.Data) != size {
		t.Fatal("the probe didn't go once the writes settled", err, size)
	}
}

// A connection skipped for a full writer drops a pacing deadline that has
// passed, so the owner's timer doesn't keep firing while it waits.
func TestFullWriterClearsDuePacing(t *testing.T) {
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
	c.pacingAt = now.Add(-time.Millisecond)
	if out, err := e.NextDatagram(now); err != nil || out != nil {
		t.Fatal("built for a full writer:", err)
	}
	if !c.pacingAt.IsZero() {
		t.Fatal("a passed pacing deadline stayed armed:", c.pacingAt)
	}
}

// A connection's last entry wakes the owner when it's written, though
// another connection's entry is still being written: the first connection
// may be holding a probe until its own writes settle.
func TestWriterWakesOwnerForAConnectionsLastEntry(t *testing.T) {
	var fake fakeWrites
	second, release := make(chan struct{}), make(chan struct{})
	fake.during = func(n int) {
		switch n {
		case 0:
			<-second // the other connection's entry is queued behind this one
		case 1:
			<-release
		}
	}
	notify := make(chan struct{}, 1)
	w := newSocketWriter(nil, notify)
	w.writeFn = fake.writer().writeFn
	s := &UDPServer{}
	a, b := &Conn{}, &Conn{}
	if !s.queueWrite(w, &writeEntry{data: []byte{1}, segment: 1, conn: a}) || !s.queueWrite(w, &writeEntry{data: []byte{2}, segment: 1, conn: b}) {
		t.Fatal("not queued")
	}
	close(second)
	defer close(release)
	select {
	case <-notify:
	case <-time.After(5 * time.Second):
		t.Fatal("the owner wasn't woken for a connection's last entry")
	}
	if a.inWriter.Load() != 0 || b.inWriter.Load() != 1 {
		t.Fatal("per-connection counts", a.inWriter.Load(), b.inWriter.Load())
	}
}

// Once a connection is closing or draining, a late write failure leaves it
// alone: removing it would drop what it still needs for its close packets
// or its quiet wait.
func TestSettleIgnoresLateErrorsWhileClosing(t *testing.T) {
	for _, state := range []string{"closing", "draining"} {
		t.Run(state, func(t *testing.T) {
			c, _, e := batchTestPair(t, wire.Version1)
			openWindow(c)
			id, err := c.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			writeQueued(t, c, id, bytes.Repeat([]byte{7}, 20*1400), false)
			now := time.Unix(101, 0)
			entry := queuedBatch(t, c, e, now)
			if state == "closing" {
				if err := c.CloseWithError(0, "", now); err != nil {
					t.Fatal(err)
				}
			} else {
				_ = c.beginDraining(errors.New("peer closed"), now) // returns its cause
				if !c.Draining() {
					t.Fatal("not draining")
				}
			}
			s := pipelineTestServer(e)
			for _, done := range []writeCompletion{
				{entry: entry, err: syscall.EMSGSIZE, final: true},
				{entry: entry, err: syscall.EMSGSIZE, partial: true, final: true},
			} {
				if s.settleWrite(done, now) || c.closed {
					t.Fatal("a late failure acted on a", state, "connection")
				}
			}
			if (state == "closing") != c.Closing() || (state == "draining") != c.Draining() {
				t.Fatal("the connection left its", state, "state")
			}
		})
	}
}

// An ACK-only packet goes to its socket's writer when the socket segments
// and the writer has room; a data packet, a DATAGRAM with a bundled ACK, or
// a packet on a socket that doesn't segment, stays inline. Base path and
// path engine alike.
func TestQueueACKOffloadsACKOnly(t *testing.T) {
	for _, owned := range []bool{false, true} {
		t.Run(map[bool]string{false: "base", true: "path"}[owned], func(t *testing.T) {
			c, peer, e := batchTestPair(t, wire.Version1, owned)
			// A number the peer skips looks like a lost packet, so the ACK for
			// it goes at once, not with the DATAGRAM.
			space, _ := batchSpace(peer)
			space.skip.period, space.skip.at = pnSkipInitialPeriod, 1<<40
			id, err := peer.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Unix(101, 0)
			writeQueued(t, peer, id, bytes.Repeat([]byte{5}, 6000), false)
			for _, p := range drain(t, peer, now) {
				if err := c.HandleDatagram(p, now); err != nil {
					t.Fatal(err)
				}
			}
			out, err := e.NextDatagram(now.Add(50 * time.Millisecond))
			if err != nil || out == nil {
				t.Fatal("no ACK owed", err)
			}
			if p := c.lastBatchPacket(); p.item != nil || !p.ack {
				t.Fatal("setup: not an ACK-only packet")
			}
			socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer socket.Close()
			s := &UDPServer{endpoint: e, socket: socket, packetConn: socket, gso: map[*net.UDPConn]bool{socket: false}}
			if out.Local.IsValid() {
				s.sockets = map[netip.AddrPort]net.PacketConn{canonicalPeer(out.Local): socket}
			}
			if s.queueACK(out) {
				t.Fatal("queued on a socket that doesn't segment")
			}
			s.gso[socket] = true
			var fake fakeWrites
			w := s.writerFor(socket)
			w.writeFn = fake.writer().writeFn
			defer w.stop()
			if !s.queueACK(out) || c.queuedWrites != 1 {
				t.Fatal("an ACK-only packet stayed inline", c.queuedWrites)
			}
			waitFor(t, "the ACK's write", func() bool { return w.pending.Load() == 0 })
			if len(fake.writes) != 1 || !bytes.Equal(fake.writes[0].data, out.Data) {
				t.Fatal("the writer didn't write the ACK")
			}
			// A DATAGRAM that carries the next owed ACK: no send item, and an
			// ACK, but application data all the same.
			if err := c.SendDatagram([]byte("application datagram")); err != nil {
				t.Fatal(err)
			}
			later := now.Add(70 * time.Millisecond)
			writeQueued(t, peer, id, []byte("one packet"), false)
			for _, p := range drain(t, peer, later) {
				if err := c.HandleDatagram(p, later); err != nil {
					t.Fatal(err)
				}
			}
			var dg *Outbound
			for range 8 {
				next, err := e.NextDatagram(later)
				if err != nil || next == nil {
					t.Fatal("no DATAGRAM packet", err)
				}
				if c.lastSentDatagram() {
					dg = next
					break
				}
				t.Log("skipped a packet: ack", c.lastBatchPacket().ack, "item", c.lastBatchPacket().item != nil)
			}
			if dg == nil {
				t.Fatal("no DATAGRAM packet")
			}
			if p := c.lastBatchPacket(); p.item != nil || !p.ack || !c.lastSentDatagram() {
				t.Fatal("setup: not a DATAGRAM with a bundled ACK", p.item != nil, p.ack, c.lastSentDatagram())
			}
			if s.queueACK(dg) {
				t.Fatal("a DATAGRAM with a bundled ACK was queued as ACK-only")
			}
			sid, err := c.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			writeQueued(t, c, sid, []byte("data"), false)
			data, err := e.NextDatagram(later.Add(10 * time.Millisecond))
			if err != nil || data == nil {
				t.Fatal("no data packet", err)
			}
			if s.queueACK(data) {
				t.Fatal("a data packet was queued as an ACK")
			}
		})
	}
}
