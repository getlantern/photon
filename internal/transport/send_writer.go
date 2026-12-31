package transport

import (
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"time"

	"github.com/getlantern/photon/internal/packet"
	"github.com/getlantern/photon/internal/recovery"
)

// A socket writer writes an owner's queued batches on one socket from a
// goroutine of its own, so the kernel's work overlaps the owner building
// the next batch (docs/PIPELINED_SENDS.md). It writes entries in the order
// they were queued and posts each one's result back to the owner, which
// settles it: errors arrive after the owner has built newer packets.

// writeQueueDepth bounds an owner's entries queued on one socket, as
// quic-go's send queue does.
const writeQueueDepth = 8

// writerFlush bounds how long an orderly close waits for writers to send
// what they hold.
const writerFlush = 100 * time.Millisecond

// writerIdle is how long a writer with nothing to do waits before exiting,
// so an idle connection's socket holds no goroutine.
const writerIdle = 100 * time.Millisecond

// writeEntry is one queued write: a GSO batch, or a single packet that had
// to queue behind a connection's earlier entries to keep their order.
type writeEntry struct {
	storage *batchBuffers // pooled; holds data and packets
	data    []byte
	segment int
	local   netip.AddrPort // as built; network, when set, names it too
	peer    netip.AddrPort
	closing bool         // a CONNECTION_CLOSE, all a closing connection sends
	src     packetSource // set when a wildcard socket must name the source
	marking recovery.ECNMark

	conn    *Conn
	jobs    []sealJob     // further packets the writer seals before writing (docs/SEAL_OFFLOAD.md)
	packets []batchPacket // nil when the packet's loss can't be settled (see settleWrite)
	first   uint64        // the first packet's number
	// What the batch was built against: its recovery, and the path's
	// network, which a migration replaces (the generation).
	sent      *recovery.Sent
	network   *pathTuple
	pathEntry bool // built on the path engine's path zero, not the base path
	// The connection's idle activity and revision before the first packet, and
	// its revision after the last (Outbound).
	idleBefore             idleActivity
	idleFrom, idleRevision uint64
	// When it was built, and whether any of it is ack-eliciting.
	sentAt    time.Time
	eliciting bool
}

// writeCompletion is a result the writer posts for an entry. An entry gets
// one final completion; an ECN rejection posts one first, before the batch
// is written again unmarked.
type writeCompletion struct {
	entry       *writeEntry
	err         error
	ecnRejected bool // the marking was rejected; the batch went again unmarked
	gsoOff      bool // the device can't segment: GSO is off for the socket
	partial     bool // err came after some of the entry's datagrams were written
	final       bool
}

type socketWriter struct {
	labelID labelID // pprof_labels.go
	socket  *net.UDPConn
	notify  chan<- struct{} // the owner's wake for completions
	// writeFn, when set (by tests), writes in place of the socket: data in
	// datagrams of segment bytes, as one segmented send if segment is less
	// than its length.
	writeFn func(data []byte, segment int, peer netip.AddrPort, marking recovery.ECNMark) error

	mu          sync.Mutex
	queue       []*writeEntry
	completions []writeCompletion
	running     bool
	stopped     bool
	kick        chan struct{}
	exited      chan struct{} // closed when a stopped writer has exited
	drained     chan struct{} // made by flush; closed when nothing is outstanding
	idle        time.Duration // writerIdle, shorter in tests

	pending     atomic.Int32   // entries queued or being written
	posted      atomic.Bool    // completions wait for the owner
	segmentable atomic.Bool    // GSO still works on the socket
	scratch     packet.Scratch // the writer's own, for sealing
}

func newSocketWriter(socket *net.UDPConn, notify chan<- struct{}) *socketWriter {
	w := &socketWriter{socket: socket, notify: notify, kick: make(chan struct{}, 1), exited: make(chan struct{}), idle: writerIdle}
	w.segmentable.Store(true)
	return w
}

// full reports whether the queue has no room for another entry.
func (w *socketWriter) full() bool { return w.pending.Load() >= writeQueueDepth }

// finished reports whether w has no goroutine, and no entry or result left.
func (w *socketWriter) finished() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.running && len(w.queue) == 0 && len(w.completions) == 0
}

// enqueue queues e, starting the writer if none is running. It reports
// false, queueing nothing, if the writer has been stopped.
func (w *socketWriter) enqueue(e *writeEntry) bool {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return false
	}
	w.queue = append(w.queue, e)
	w.pending.Add(1)
	start := !w.running
	w.running = true
	w.mu.Unlock()
	if start {
		go w.run()
	} else {
		select {
		case w.kick <- struct{}{}:
		default:
		}
	}
	return true
}

func (w *socketWriter) run() {
	labelGoroutine("writer", w.labelID)
	idle := time.NewTimer(w.idle)
	defer idle.Stop()
	for {
		w.mu.Lock()
		for len(w.queue) == 0 {
			if w.stopped {
				w.running = false
				w.mu.Unlock()
				close(w.exited)
				return
			}
			w.mu.Unlock()
			idle.Reset(w.idle)
			select {
			case <-w.kick:
			case <-idle.C:
				// The exit and an enqueue are decided under the lock: an
				// entry queued meanwhile is seen here, never stranded.
				w.mu.Lock()
				if len(w.queue) == 0 && !w.stopped {
					w.running = false
					w.mu.Unlock()
					return
				}
				w.mu.Unlock()
			}
			w.mu.Lock()
		}
		e := w.queue[0]
		w.queue[0] = nil
		w.queue = w.queue[1:]
		w.mu.Unlock()
		w.write(e)
	}
}

// write writes e and posts its result. A completion is posted before
// anything later is written, the unmarked retry included, so the owner
// settles it before any ACK that could depend on it arrives.
func (w *socketWriter) write(e *writeEntry) {
	if len(e.jobs) != 0 {
		if err := sealJobs(&w.scratch, e.data, e.jobs); err != nil {
			// The owner checked each job as it built it: this is a bug,
			// and the owner removes the connection for it, as for any
			// write error.
			left := w.pending.Add(-1)
			if left == 0 {
				w.signalDrained()
			}
			if e.conn != nil {
				e.conn.inWriter.Add(-1)
			}
			w.post(writeCompletion{entry: e, err: err, final: true}, true)
			return
		}
	}
	marking := e.marking
	written, err := w.writeOnce(e, marking)
	if err != nil && written == 0 && marking != recovery.NotECT && unsupportedECNError(err) {
		w.post(writeCompletion{entry: e, ecnRejected: true}, true)
		marking = recovery.NotECT
		written, err = w.writeOnce(e, marking)
	}
	gsoOff := false
	if err != nil && written == 0 && e.segment < len(e.data) && gsoUnsupportedError(err) {
		// The device can't segment: GSO goes off for the socket, and the
		// batch goes one datagram at a time.
		w.segmentable.Store(false)
		gsoOff = true
		written, err = w.writeDatagrams(e, marking)
	}
	// Some datagrams on the wire and some not: the entry can't be settled
	// as wholly unsent, so the owner removes the connection, as a
	// synchronous write failing partway does, unless its path has left the
	// address or its network is gone.
	partial := err != nil && written > 0
	left := w.pending.Add(-1)
	if left == 0 {
		w.signalDrained()
	}
	// The owner needs waking only when a result changes what it would do:
	// an error to handle, a full queue with room again, or a connection's
	// last entry done, which its held probe waits for, though another
	// connection's entries remain. A success otherwise just lowers a count,
	// which the owner settles at its next wake anyway.
	connDone := e.conn != nil && e.conn.inWriter.Add(-1) == 0
	wake := err != nil || gsoOff || left == writeQueueDepth-1 || left == 0 || connDone
	w.post(writeCompletion{entry: e, err: err, gsoOff: gsoOff, partial: partial, final: true}, wake)
}

// writeOnce writes e, segmented if it can be, and reports how many of its
// datagrams were written: a segmented send writes all or none.
func (w *socketWriter) writeOnce(e *writeEntry, marking recovery.ECNMark) (int, error) {
	if e.segment >= len(e.data) || !w.segmentable.Load() {
		return w.writeDatagrams(e, marking)
	}
	var err error
	if w.writeFn != nil {
		err = w.writeFn(e.data, e.segment, e.peer, marking)
	} else {
		_, err = writeGSOFrom(w.socket, e.data, e.segment, e.peer, e.src, marking)
	}
	if err != nil {
		return 0, err
	}
	return (len(e.data) + e.segment - 1) / e.segment, nil
}

// writeDatagrams writes e one datagram at a time, stopping at the first
// failure, and reports how many were written.
func (w *socketWriter) writeDatagrams(e *writeEntry, marking recovery.ECNMark) (int, error) {
	written := 0
	for start := 0; start < len(e.data); start += e.segment {
		if err := w.writeDatagram(e.data[start:min(start+e.segment, len(e.data))], e.peer, e.src, marking); err != nil {
			return written, err
		}
		written++
	}
	return written, nil
}

func (w *socketWriter) writeDatagram(datagram []byte, peer netip.AddrPort, src packetSource, marking recovery.ECNMark) error {
	if w.writeFn != nil {
		return w.writeFn(datagram, len(datagram), peer, marking)
	}
	return writeDatagramTo(w.socket, datagram, peer, src, marking)
}

func writeDatagramTo(socket *net.UDPConn, datagram []byte, peer netip.AddrPort, src packetSource, marking recovery.ECNMark) error {
	var err error
	if marking == recovery.NotECT && !src.addr.IsValid() {
		_, err = writePlainDatagram(socket, datagram, peer)
	} else {
		_, err = writeDatagramFrom(socket, datagram, peer, src, marking)
	}
	return err
}

func (w *socketWriter) post(c writeCompletion, wake bool) {
	w.mu.Lock()
	w.completions = append(w.completions, c)
	w.mu.Unlock()
	w.posted.Store(true)
	if !wake {
		return
	}
	select {
	case w.notify <- struct{}{}:
	default:
	}
}

// take returns the completions posted so far, appended to into.
func (w *socketWriter) take(into []writeCompletion) []writeCompletion {
	if !w.posted.Load() {
		return into
	}
	w.mu.Lock()
	into = append(into, w.completions...)
	clear(w.completions)
	w.completions = w.completions[:0]
	w.posted.Store(false)
	w.mu.Unlock()
	return into
}

// flush waits until nothing is queued or being written, or until deadline.
// The count falls to zero outside mu, but signalDrained then takes mu, so
// either flush sees zero or its channel exists to be closed.
func (w *socketWriter) flush(deadline time.Time) {
	w.mu.Lock()
	if w.pending.Load() == 0 {
		w.mu.Unlock()
		return
	}
	if w.drained == nil {
		w.drained = make(chan struct{})
	}
	drained := w.drained
	w.mu.Unlock()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-drained:
	case <-timer.C:
	}
}

// signalDrained closes flush's channel if nothing is outstanding. It checks
// again under mu: an entry enqueued since the count fell to zero, which
// enqueue counts under mu, leaves the channel for its own write to close.
func (w *socketWriter) signalDrained() {
	w.mu.Lock()
	if w.drained != nil && w.pending.Load() == 0 {
		close(w.drained)
		w.drained = nil
	}
	w.mu.Unlock()
}

// stop stops the writer: nothing more is queued, and once its current write
// returns it exits. It returns the entries it never wrote, for the owner to
// release, and a channel closed when it has exited.
func (w *socketWriter) stop() ([]*writeEntry, <-chan struct{}) {
	w.mu.Lock()
	w.stopped = true
	unwritten := w.queue
	w.queue = nil
	left := w.pending.Add(-int32(len(unwritten)))
	running := w.running
	w.mu.Unlock()
	if left == 0 {
		w.signalDrained()
	}
	if !running {
		return unwritten, closedChannel
	}
	select {
	case w.kick <- struct{}{}:
	default:
	}
	return unwritten, w.exited
}

var closedChannel = func() chan struct{} { c := make(chan struct{}); close(c); return c }()
