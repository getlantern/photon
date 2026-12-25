// Package stream implements stream state independently of packets and sockets.
// Callers serialize access, including streams sharing connection flow credit.
package stream

import (
	"errors"
	"io"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/getlantern/photon/internal/wire"
)

var (
	ErrFlowControl   = errors.New("quic: receive flow control limit exceeded")
	ErrFinalSize     = errors.New("quic: inconsistent stream final size")
	ErrDataConflict  = errors.New("quic: conflicting stream data")
	ErrWouldBlock    = errors.New("quic: stream has no contiguous data available")
	ErrReceiveWindow = errors.New("quic: invalid receive window")
)

type ResetError struct{ Code uint64 }

func (e *ResetError) Error() string { return "quic: stream reset by peer" }

// Flow accounts the sum of each stream's highest received offset, including
// final sizes from RESET_STREAM. Reading never rolls back Charged; consumption
// can instead be used by the connection to advertise a larger MAX_DATA.
//
// Limit and Charged belong to the connection owner. Consumption is added by
// readers of the connection's streams on their own goroutines (Receive.ReadWait),
// so it is atomic, and only grows; nudgeAt is the consumption at which a
// reader should ask the owner to advertise more credit (SetNudge).
type Flow struct {
	limit, charged uint64
	consumed       atomic.Uint64
	read           atomic.Uint64 // consumed without what resets and discards skipped
	nudgeAt        atomic.Uint64
	heldUp         atomic.Uint64 // the sum of the streams' heldUp
	stalled        uint64        // the most heldUp was as a gap closed, since TakeStalled; owner only
}

func NewFlow(limit uint64) (*Flow, error) {
	if limit > wire.MaxVarint {
		return nil, ErrFlowControl
	}
	f := &Flow{limit: limit}
	f.nudgeAt.Store(math.MaxUint64)
	return f, nil
}
func (f *Flow) Limit() uint64    { return f.limit }
func (f *Flow) Charged() uint64  { return f.charged }
func (f *Flow) Consumed() uint64 { return f.consumed.Load() }

// Read returns the bytes read from the connection's streams, excluding those
// resets and discards skipped.
func (f *Flow) Read() uint64 { return f.read.Load() }

// HeldUp returns the bytes gaps now hold up across the connection's streams.
func (f *Flow) HeldUp() uint64 { return f.heldUp.Load() }

// TakeStalled returns the most bytes gaps held up at once across the
// connection's streams, when one of the gaps closed, since the last call.
// Owner only.
func (f *Flow) TakeStalled() uint64 {
	stalled := f.stalled
	f.stalled = 0
	return stalled
}

// SetNudge sets the consumption at which readers ask the owner for more
// connection credit; math.MaxUint64 disables it. Owner only.
func (f *Flow) SetNudge(at uint64) { f.nudgeAt.Store(at) }

// Nudge returns the consumption set by SetNudge.
func (f *Flow) Nudge() uint64 { return f.nudgeAt.Load() }
func (f *Flow) SetLimit(limit uint64) error {
	if limit < f.limit || limit > wire.MaxVarint {
		return ErrFlowControl
	}
	f.limit = limit
	return nil
}

// Receive grows a circular buffer to cover the span of retained bytes.
// Advertised capacity and allocated storage are independent; an initial small
// contiguous span needs at most 4 KiB of payload storage with a large window.
// Idle streams and empty terminal streams need no payload storage.
// Advertised stream credit cannot extend
// beyond the consumed offset plus its capacity, so any flow-control-compliant
// fragment fits without allocating memory proportional to a peer's offset.
// Stream IDs, directionality, and stream-count limits belong to the manager.
type Receive struct {
	// mu guards every field: the connection owner pushes data and terminal
	// state, while the application reads on its own goroutine (ReadWait).
	mu         sync.Mutex
	ready      chan struct{} // closed when a waiting reader may progress
	nudgeAt    uint64        // offset at which a reader asks for stream credit; MaxUint64 disables
	canceled   error         // set by Cancel: every later read returns it
	stopped    error         // set by Stop: a read that would block returns it
	drainNoted bool          // a reader has reported the stream drained
	read       uint64        // bytes read (not reset or discarded): window growth samples these
	buffered   uint64
	waitFor    uint64 // in-order bytes a blocked read needs; 0 once one succeeds or gives up
	heldUp     uint64 // what flow.heldUp includes for this stream (noteHeldUpLocked)
	stalled    uint64 // the most heldUp was as a gap closed, since GrowthState
	// inOrder bytes from next are all present, and their bits stay clear:
	// in-order data, the common case, costs no bitmap work. Bits mark only
	// outOfOrder bytes beyond them, and never the byte at next+inOrder,
	// which joins the in-order run as soon as it arrives. buffered is
	// inOrder+outOfOrder.
	inOrder, outOfOrder           uint64
	capacity                      int
	flow                          *Flow
	data                          []byte
	present                       []uint64
	storage                       *ringStorage // owns data and present: pooled (receive_storage.go)
	next, highest, limit, final   uint64
	finalKnown, eofRead           bool
	reset                         *ResetError
	reliable                      uint64
	partialReset, resetSuppressed bool
	batch                         *WakeBatch // defers Push's wake while its owner's burst is open
	held                          bool       // listed in batch, its wake deferred
}

// WakeBatch lets the connection owner wake a stream's reader once per
// receive burst rather than once per Push (docs/HANDOFFS.md, step 2). Only
// the goroutine that pushes to its streams may use it, and only between
// Begin and Flush does it defer anything: every other Push wakes at once.
type WakeBatch struct {
	open bool
	held []*Receive
	// ended asks the owner to end the burst early (EndBurst); limit, when
	// not zero, caps how many datagrams it may hold (LimitBurst).
	ended bool
	limit int
}

// EndBurst asks the owner to end the open burst after the datagram it is
// handling: something in it, such as an ACK owed at once, shouldn't wait for
// the rest of the burst.
func (b *WakeBatch) EndBurst() {
	if b.open {
		b.ended = true
	}
}

// LimitBurst caps the open burst at n datagrams.
func (b *WakeBatch) LimitBurst(n int) {
	if b.open && (b.limit == 0 || n < b.limit) {
		b.limit = n
	}
}

// Stop reports whether the owner should end the burst once it has handled
// handled datagrams: EndBurst was called, or LimitBurst's cap is reached.
func (b *WakeBatch) Stop(handled int) bool {
	return b.ended || (b.limit != 0 && handled >= b.limit)
}

// Begin opens a burst: until Flush, Push records its stream instead of
// waking the reader.
func (b *WakeBatch) Begin() { b.open, b.ended, b.limit = true, false, 0 }

// Flush closes the burst and wakes each stream Push recorded.
func (b *WakeBatch) Flush() {
	b.open = false
	for i, r := range b.held {
		r.mu.Lock()
		r.held = false
		r.wakeLocked()
		r.mu.Unlock()
		b.held[i] = nil
	}
	b.held = b.held[:0]
}

// SetWakeBatch makes Push defer its wakes to b while b's burst is open.
func (r *Receive) SetWakeBatch(b *WakeBatch) {
	r.mu.Lock()
	r.batch = b
	r.mu.Unlock()
}

func NewReceive(flow *Flow, capacity int, limit uint64) (*Receive, error) {
	if flow == nil || capacity < 1 || capacity > 16<<20 || limit > uint64(capacity) {
		return nil, ErrReceiveWindow
	}
	return &Receive{flow: flow, capacity: capacity, limit: limit, nudgeAt: math.MaxUint64}, nil
}

// The exported methods below lock the receive state; the owner calls them,
// and ReadWait is the application's. Methods that can let a waiting reader
// progress wake it.

func (r *Receive) Offset() uint64 { r.mu.Lock(); defer r.mu.Unlock(); return r.offsetLocked() }
func (r *Receive) Limit() uint64  { r.mu.Lock(); defer r.mu.Unlock(); return r.limitLocked() }
func (r *Receive) Highest() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.highestLocked()
}
func (r *Receive) FinalSize() (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.finalSizeLocked()
}

// noteHeldUpLocked updates the stream's and the connection's count of bytes
// that arrived but wait behind a missing one that the application has already
// tried to read: what the network, not the application, is holding up. Call it
// after anything that changes waitFor, inOrder or outOfOrder.
func (r *Receive) noteHeldUpLocked() {
	held := uint64(0)
	if r.inOrder < r.waitFor {
		held = r.outOfOrder
	}
	if held != r.heldUp {
		r.flow.heldUp.Add(held - r.heldUp) // wraps to subtract
		r.heldUp = held
	}
}

// noteReadLocked records whether a read or peek that returned err is blocked,
// which it reports, and how many in-order bytes it then waits for.
func (r *Receive) noteReadLocked(err error, need int) (blocked bool) {
	r.waitFor = 0
	if blocked = errors.Is(err, ErrWouldBlock); blocked {
		r.waitFor = uint64(need)
	}
	r.noteHeldUpLocked()
	return blocked
}

// StopWaiting says that a read ReadWait told to wait has given up.
func (r *Receive) StopWaiting() {
	r.mu.Lock()
	r.waitFor = 0
	r.noteHeldUpLocked()
	r.mu.Unlock()
}

// GrowthState reports what window growth needs to know: whether the final
// size is known, and the most that was held up (noteHeldUpLocked) when a
// missing byte arrived, since the last call.
func (r *Receive) GrowthState() (final bool, stalled uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	stalled, r.stalled = r.stalled, 0
	return r.finalKnown, stalled
}
func (r *Receive) Complete() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.completeLocked() }

// Ended reports, as one snapshot, whether all of the stream's data has
// arrived (complete) and whether the application has read it to its end
// (drained): a reader can drain the stream between two separate calls.
func (r *Receive) Ended() (complete, drained bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.completeLocked(), r.drainedLocked()
}
func (r *Receive) Drained() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.drainedLocked() }
func (r *Receive) SetLimit(limit uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.setLimitLocked(limit)
}
func (r *Receive) Grow(capacity int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.growLocked(capacity)
}
func (r *Receive) Push(offset uint64, data []byte, fin bool) error {
	_, err := r.PushState(offset, data, fin)
	return err
}

// PushedState is what FinalSize and Complete would report just after a Push,
// read under its lock. Exact is false once the stream was reset: callers then
// ask the stream again, a conservative fallback for a rare path whose
// completeness rules (a reliable prefix, drainage) differ.
type PushedState struct {
	Final                uint64
	FinalKnown, Complete bool
	Exact                bool
	HeldUp               uint64 // bytes a gap holds up a waiting reader from
}

// PushState is Push, also reporting the stream's state after it.
func (r *Receive) PushState(offset uint64, data []byte, fin bool) (PushedState, error) {
	// Without defers: it runs for every STREAM frame received.
	r.mu.Lock()
	var err error
	if b := r.batch; b != nil && b.open {
		if !r.held {
			r.held = true
			b.held = append(b.held, r)
		}
		err = r.pushLocked(offset, data, fin)
	} else {
		err = r.pushLocked(offset, data, fin)
		r.wakeLocked()
	}
	r.noteHeldUpLocked()
	state := PushedState{Final: r.final, FinalKnown: r.finalKnown, Complete: r.completeLocked(), Exact: r.reset == nil, HeldUp: r.heldUp}
	r.mu.Unlock()
	return state, err
}
func (r *Receive) Reset(final, code uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	defer r.wakeLocked()
	defer r.noteHeldUpLocked()
	return r.resetLocked(final, code)
}
func (r *Receive) ResetAt(final, reliable, code uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	defer r.wakeLocked()
	defer r.noteHeldUpLocked()
	return r.resetAtLocked(final, reliable, code)
}
func (r *Receive) Read(dst []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, err := r.readLocked(dst)
	r.noteReadLocked(err, 1)
	return n, err
}
func (r *Receive) Peek(dst []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, err := r.peekLocked(dst)
	r.noteReadLocked(err, len(dst))
	return n, err
}
func (r *Receive) DiscardComplete() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	defer r.wakeLocked()
	return r.discardCompleteLocked()
}
func (r *Receive) TerminalError() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.terminalErrorLocked()
}
func (r *Receive) PartialResetInfo() (final, code uint64, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.partialResetInfoLocked()
}

// Discard drops buffered data no read will take, once reading has ended
// (Cancel) or the stream is being disposed of; terminal state is kept.
// Owner only.
func (r *Receive) Discard() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.releaseStorageLocked()
	r.buffered = 0
	r.wakeLocked()
}

// Stop ends an incomplete stream's reader when the connection stops without
// failing, as when its endpoint shuts down: a read that would wait returns
// err instead, and a waiting reader wakes. Unlike End it leaves an earlier
// cancellation's error, and drops nothing itself; the connection's close
// releases the stream's storage. Owner only.
func (r *Receive) Stop(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.completeLocked() || r.stopped != nil {
		return
	}
	r.stopped = err
	r.wakeLocked()
}

// Wake wakes a waiting reader without changing anything, so it rechecks
// what it waits for, such as a deadline set meanwhile.
func (r *Receive) Wake() {
	r.mu.Lock()
	r.wakeLocked()
	r.mu.Unlock()
}

// End is the connection's end for the stream's reader, decided under the
// receive lock so a concurrent read can't straddle it: a complete stream stays
// readable to its end, while an incomplete one drops what it has buffered and
// fails every later read with err, which replaces an earlier cancellation, as
// the connection's error took precedence before. Owner only.
func (r *Receive) End(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.completeLocked() {
		return
	}
	r.releaseStorageLocked()
	r.buffered = 0
	r.canceled = err
	r.wakeLocked()
}

// Cancel makes every later read return err, as the application's CancelRead
// does, and wakes a waiting reader. Owner only.
func (r *Receive) Cancel(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.canceled == nil {
		r.canceled = err
	}
	r.waitFor = 0
	r.noteHeldUpLocked()
	r.wakeLocked()
}

// SetNudge sets the offset at which a reader asks the owner for more stream
// credit; math.MaxUint64 disables it. Owner only.
func (r *Receive) SetNudge(at uint64) { r.mu.Lock(); r.nudgeAt = at; r.mu.Unlock() }

// Consumed returns the bytes read from the stream, excluding those a reset
// or a discard skipped: the application's consumption, for window growth.
func (r *Receive) Consumed() uint64 { r.mu.Lock(); defer r.mu.Unlock(); return r.read }

// Nudge returns the offset set by SetNudge.
func (r *Receive) Nudge() uint64 { r.mu.Lock(); defer r.mu.Unlock(); return r.nudgeAt }

func (r *Receive) wakeLocked() {
	if r.ready != nil {
		close(r.ready)
		r.ready = nil
	}
}

// ReadWait is the application's read, on its own goroutine: it reads (or,
// with peek, peeks) as Read and Peek do. When it would block, it returns a
// channel that closes once data or a terminal state may let it progress.
// notify reports that the owner must now act on this stream: consumption
// reached the stream's or the connection's credit target, or this read was
// the first to find the stream drained (its terminal state read).
func (r *Receive) ReadWait(dst []byte, peek bool) (n int, err error, wait <-chan struct{}, notify bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.canceled != nil {
		return 0, r.canceled, nil, false
	}
	need := 1
	if peek {
		need = len(dst)
		n, err = r.peekLocked(dst)
	} else {
		n, err = r.readLocked(dst)
	}
	if r.noteReadLocked(err, need) {
		if r.stopped != nil {
			return n, r.stopped, nil, false
		}
		if r.ready == nil {
			r.ready = make(chan struct{})
		}
		return n, err, r.ready, false
	}
	if peek {
		return n, err, nil, false
	}
	if n > 0 && (r.next >= r.nudgeAt || r.flow.consumed.Load() >= r.flow.nudgeAt.Load()) {
		notify = true
	}
	if !r.drainNoted && r.drainedLocked() {
		r.drainNoted, notify = true, true
	}
	return n, err, nil, notify
}
func (r *Receive) offsetLocked() uint64            { return r.next }
func (r *Receive) limitLocked() uint64             { return r.limit }
func (r *Receive) highestLocked() uint64           { return r.highest }
func (r *Receive) finalSizeLocked() (uint64, bool) { return r.final, r.finalKnown }
func (r *Receive) completeLocked() bool {
	if r.reset != nil {
		return r.drainedLocked() || r.buffered == r.reliable-r.next
	}
	return r.finalKnown && r.buffered == r.final-r.next
}
func (r *Receive) setLimitLocked(limit uint64) error {
	if limit < r.limit || limit > wire.MaxVarint || limit-r.next > uint64(r.capacity) {
		return ErrReceiveWindow
	}
	r.limit = limit
	return nil
}

// Grow raises the receive window capacity without granting additional credit
// or allocating payload storage.
// The owner must separately advertise and install a new limit. Unread bytes,
// gaps, final size and shared flow accounting are preserved. A ring the stream
// has keeps serving it, and grows when a push needs more: dropping an empty
// one made each growth of an autotuned window rebuild it from the smallest
// size, allocating afresh past the pooled sizes. Shrinking is not supported.
func (r *Receive) growLocked(capacity int) error {
	if capacity < r.capacity || capacity > 16<<20 {
		return ErrReceiveWindow
	}
	if capacity == r.capacity {
		return nil
	}
	r.capacity = capacity
	return nil
}

// minReceiveStorage is a stream's first ring size. Small messages, the common
// case for request/response streams, then pay for what they carry rather than
// 4 KiB; larger ones double from here.
const minReceiveStorage = 512

// ensureStorage covers the incoming span measured from the consumed offset.
// Existing bytes already fit the old ring; expansion remaps only occupied bits.
// A sparse far-ahead fragment can still require the entire advertised window.
func (r *Receive) ensureStorage(span int) {
	oldSize := len(r.data)
	if span <= oldSize {
		return
	}
	size := min(r.capacity, max(minReceiveStorage, oldSize))
	for size < span {
		size = min(r.capacity, size*2)
	}
	storage := getRing(size)
	data, present := storage.data, storage.present
	if r.inOrder != 0 {
		copyRing(data, int(r.next%uint64(size)), r.data, int(r.next%uint64(oldSize)), int(r.inOrder))
	}
	if r.outOfOrder != 0 {
		// Move each run of out-of-order bytes whole.
		start := int(r.next % uint64(oldSize))
		for word, occupied := range r.present {
			for occupied != 0 {
				bit := bits.TrailingZeros64(occupied)
				run := min(bits.TrailingZeros64(^(occupied >> uint(bit))), 64-bit)
				index := word*64 + bit
				// A full window's last byte sits just before start, and
				// its first at start: a run crossing start is two runs.
				if index < start && index+run > start {
					run = start - index
				}
				occupied &^= receiveMask(bit, run)
				distance := (index - start + oldSize) % oldSize
				next := int((r.next + uint64(distance)) % uint64(size))
				first := min(run, size-next)
				copy(data[next:next+first], r.data[index:index+first])
				markPresent(present, next, first)
				if first < run {
					copy(data, r.data[index+first:index+run])
					markPresent(present, 0, run-first)
				}
			}
		}
	}
	putRing(r.storage)
	r.storage, r.data, r.present = storage, data, present
}

func (r *Receive) validate(end uint64, final bool) error {
	if r.finalKnown && (end > r.final || (final && end != r.final)) {
		return ErrFinalSize
	}
	if final && end < r.highest {
		return ErrFinalSize
	}
	if end > r.limit {
		return ErrFlowControl
	}
	delta := uint64(0)
	if end > r.highest {
		delta = end - r.highest
	}
	if delta > r.flow.limit-r.flow.charged {
		return ErrFlowControl
	}
	return nil
}
func (r *Receive) commit(end uint64, final bool) {
	if end > r.highest {
		r.flow.charged += end - r.highest
		r.highest = end
	}
	if final {
		r.final, r.finalKnown = end, true
	}
}

// Push copies new bytes only after validating the entire frame. Duplicate data
// below the consumed offset is ignored; buffered overlaps must agree.
func (r *Receive) pushLocked(offset uint64, data []byte, fin bool) error {
	if offset > wire.MaxVarint || uint64(len(data)) > wire.MaxVarint-offset {
		return ErrFlowControl
	}
	end := offset + uint64(len(data))
	if err := r.validate(end, fin); err != nil {
		return err
	}
	if r.drainedLocked() || end <= r.next {
		r.commit(end, fin)
		return nil
	}
	if offset < r.next {
		data = data[r.next-offset:]
		offset = r.next
	}
	if r.reset != nil {
		if offset >= r.reliable {
			r.commit(end, fin)
			return nil
		}
		if end > r.reliable {
			data = data[:r.reliable-offset]
		}
	}
	// Empty frames can advance accounting without storage. Trimming for a
	// partial reset above ensures discarded suffix bytes do not drive allocation.
	if len(data) == 0 {
		r.commit(end, fin)
		return nil
	}
	r.ensureStorage(int(offset + uint64(len(data)) - r.next))
	ringSize := len(r.data)
	// Validate every overlap before committing either flow accounting or new
	// bytes. Below the in-order frontier every byte is present.
	contig := r.next + r.inOrder
	if offset < contig {
		n := int(min(offset+uint64(len(data)), contig) - offset)
		if !ringEqual(r.data, int(offset%uint64(ringSize)), data[:n]) {
			return ErrDataConflict
		}
	}
	from := max(offset, contig)
	tail := data[min(from-offset, uint64(len(data))):]
	if r.outOfOrder != 0 {
		// Beyond it, inspect only occupied positions.
		index := int(from % uint64(ringSize))
		for pos := 0; pos < len(tail); {
			shift := index % 64
			n := min(len(tail)-pos, ringSize-index, 64-shift)
			occupied := r.present[index/64] & receiveMask(shift, n)
			for occupied != 0 {
				bit := bits.TrailingZeros64(occupied)
				if r.data[index+bit-shift] != tail[pos+bit-shift] {
					return ErrDataConflict
				}
				occupied &= occupied - 1
			}
			pos, index = pos+n, index+n
			if index == ringSize {
				index = 0
			}
		}
	}
	r.commit(end, fin)
	if len(tail) == 0 {
		return nil
	}
	index := int(from % uint64(ringSize))
	copyRing(r.data, index, tail, 0, len(tail))
	if from != contig {
		added := uint64(markRing(r.present, ringSize, index, len(tail)))
		r.outOfOrder += added
		r.buffered += added
		return nil
	}
	// The frontier advances over the new bytes, and then over any
	// out-of-order run they now reach.
	var already uint64
	if r.outOfOrder != 0 {
		if r.heldUp != 0 {
			r.stalled = max(r.stalled, r.heldUp)
			r.flow.stalled = max(r.flow.stalled, r.flow.heldUp.Load())
		}
		already = uint64(clearRing(r.present, ringSize, index, len(tail)))
		r.outOfOrder -= already
	}
	r.inOrder += uint64(len(tail))
	r.buffered += uint64(len(tail)) - already
	for r.outOfOrder != 0 {
		p := int((r.next + r.inOrder) % uint64(ringSize))
		run := presentRun(r.present, p, ringSize-p)
		if run == 0 {
			break
		}
		clearPresent(r.present, p, run)
		r.outOfOrder -= uint64(run)
		r.inOrder += uint64(run)
	}
	return nil
}

// Reset charges the final size and discards the delivery obligation. Ordinary
// resets retain the first code; once ResetAt is used, code changes are invalid.
func (r *Receive) resetLocked(final, code uint64) error {
	return r.resetAt(final, 0, code, false)
}

// ResetAt guarantees delivery through reliable before surfacing the reset.
// Reordered larger reliable sizes cannot increase a previous obligation.
func (r *Receive) resetAtLocked(final, reliable, code uint64) error {
	if reliable > final {
		return wire.ErrFrame
	}
	return r.resetAt(final, reliable, code, true)
}

func (r *Receive) resetAt(final, reliable, code uint64, partial bool) error {
	if final > wire.MaxVarint || code > wire.MaxVarint {
		return ErrFinalSize
	}
	if err := r.validate(final, true); err != nil {
		return err
	}
	if r.reset != nil && (partial || r.partialReset) && code != r.reset.Code {
		return ErrStreamState
	}
	r.commit(final, true)
	r.partialReset = r.partialReset || partial
	if r.reset == nil {
		r.reset = &ResetError{Code: code}
		r.reliable = reliable
		r.resetSuppressed = r.eofRead
	} else {
		r.reliable = min(r.reliable, reliable)
	}
	if r.next >= r.reliable {
		r.finishReset()
		return nil
	}
	// Drop bytes beyond the current obligation. Iterate occupied bitmap bits,
	// bounded by the receive window, never the peer's absolute stream offset.
	if r.buffered == 0 {
		return nil
	}
	if contig := r.next + r.inOrder; contig > r.reliable {
		r.buffered -= contig - r.reliable
		r.inOrder -= contig - r.reliable
	}
	ringSize := len(r.data)
	start := int(r.next % uint64(ringSize))
	for word, occupied := range r.present {
		for occupied != 0 {
			bit := bits.TrailingZeros64(occupied)
			index := word*64 + bit
			distance := (index - start + ringSize) % ringSize
			if r.next+uint64(distance) >= r.reliable {
				r.present[word] &^= uint64(1) << uint(bit)
				r.buffered--
				r.outOfOrder--
			}
			occupied &= occupied - 1
		}
	}
	return nil
}

func (r *Receive) finishReset() {
	r.flow.consumed.Add(r.final - r.next)
	r.next = r.final
	r.releaseStorageLocked()
	r.buffered = 0
}

// Read returns ErrWouldBlock when a packet gap prevents progress; a socket/API
// adapter will turn this into waiting and support cancellation/deadlines.
func (r *Receive) readLocked(dst []byte) (int, error) {
	if r.reset != nil && !r.resetSuppressed && r.next >= r.reliable {
		return 0, r.reset
	}
	if len(dst) == 0 {
		return 0, nil
	}
	// Only the in-order run is readable, and it needs no bitmap work.
	n := int(min(uint64(len(dst)), r.inOrder))
	if n > 0 {
		copyRing(dst, 0, r.data, int(r.next%uint64(len(r.data))), n)
		r.inOrder -= uint64(n)
		r.buffered -= uint64(n)
		r.next += uint64(n)
	}

	r.flow.consumed.Add(uint64(n))
	r.read += uint64(n)
	r.flow.read.Add(uint64(n))
	if r.reset != nil && !r.resetSuppressed && r.next >= r.reliable {
		r.finishReset()
		return n, r.reset
	}
	if r.finalKnown && r.next == r.final {
		r.eofRead = true
		r.releaseStorageLocked()
		return n, io.EOF
	}
	if n > 0 {
		return n, nil
	}
	return 0, ErrWouldBlock
}

func (r *Receive) drainedLocked() bool { return r.eofRead || (r.reset != nil && r.next >= r.reliable) }

// DiscardComplete releases unread terminal data after application cancellation.
func (r *Receive) discardCompleteLocked() error {
	if !r.completeLocked() {
		return ErrWouldBlock
	}
	r.flow.consumed.Add(r.final - r.next)
	r.next = r.final
	r.buffered = 0
	r.eofRead = true
	r.releaseStorageLocked()
	return nil
}

// receiveMask covers a nonempty span contained within one bitmap word.
func receiveMask(shift, n int) uint64 {
	return (^uint64(0) >> uint(64-n)) << uint(shift)
}

// copyRing copies n bytes from src at srcStart to dst at dstStart, either of
// which may be a ring (it wraps at its length) or a plain slice (n fits).
func copyRing(dst []byte, dstStart int, src []byte, srcStart, n int) {
	for n > 0 {
		c := min(n, len(dst)-dstStart, len(src)-srcStart)
		copy(dst[dstStart:dstStart+c], src[srcStart:srcStart+c])
		dstStart, srcStart, n = dstStart+c, srcStart+c, n-c
		if dstStart == len(dst) {
			dstStart = 0
		}
		if srcStart == len(src) {
			srcStart = 0
		}
	}
}

// ringEqual reports whether ring holds b from index, wrapping at its end.
func ringEqual(ring []byte, index int, b []byte) bool {
	first := min(len(b), len(ring)-index)
	return string(ring[index:index+first]) == string(b[:first]) && string(ring[:len(b)-first]) == string(b[first:])
}

// markRing is markPresent over a ring of size positions, wrapping.
func markRing(present []uint64, size, index, n int) int {
	first := min(n, size-index)
	return markPresent(present, index, first) + markPresent(present, 0, n-first)
}

// clearRing clears n positions' bits from index in a ring of size
// positions, wrapping, and returns how many were set.
func clearRing(present []uint64, size, index, n int) int {
	first := min(n, size-index)
	return clearCounted(present, index, first) + clearCounted(present, 0, n-first)
}

func clearCounted(present []uint64, index, n int) (cleared int) {
	for n > 0 {
		shift := index % 64
		c := min(n, 64-shift)
		mask := receiveMask(shift, c)
		w := &present[index/64]
		cleared += bits.OnesCount64(*w & mask)
		*w &^= mask
		index, n = index+c, n-c
	}
	return cleared
}

// markPresent sets the bits of n positions from index, a word at a time,
// and returns how many were not set before.
func markPresent(present []uint64, index, n int) (added int) {
	for n > 0 {
		shift := index % 64
		c := min(n, 64-shift)
		mask := receiveMask(shift, c)
		w := &present[index/64]
		added += bits.OnesCount64(mask &^ *w)
		*w |= mask
		index, n = index+c, n-c
	}
	return added
}

// clearPresent clears the bits of n positions from index.
func clearPresent(present []uint64, index, n int) {
	for n > 0 {
		shift := index % 64
		c := min(n, 64-shift)
		present[index/64] &^= receiveMask(shift, c)
		index, n = index+c, n-c
	}
}

// presentRun returns how many consecutive positions from index, up to limit,
// have their bits set.
func presentRun(present []uint64, index, limit int) int {
	run := 0
	for run < limit {
		shift := (index + run) % 64
		ones := min(bits.TrailingZeros64(^(present[(index+run)/64] >> uint(shift))), 64-shift)
		run += ones
		if ones < 64-shift {
			break
		}
	}
	return min(run, limit)
}

// TerminalError reports the completed receive outcome without consuming data.
// A partial reset can be complete (prefix buffered) without being drained.
func (r *Receive) terminalErrorLocked() error {
	if !r.completeLocked() {
		return ErrWouldBlock
	}
	if r.reset != nil && !r.resetSuppressed {
		return r.reset
	}
	return io.EOF
}

// PartialResetInfo exposes immutable validation metadata for recent retirement.
func (r *Receive) partialResetInfoLocked() (final, code uint64, ok bool) {
	if !r.partialReset || r.reset == nil {
		return 0, 0, false
	}
	return r.final, r.reset.Code, true
}
