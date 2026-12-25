package transport

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/wire"
)

// A frame must remain portable to any validated 1200-byte path, including
// after migration or MTU fallback. Reserve the maximum short-header CID (20),
// four-byte packet number, AEAD tag, and STREAM ID/offset/length encodings.
// A 0-RTT long header also carries a version, both CIDs and a length.
const portableEarlyStreamPayload = 1200 - (1 + 4 + 1 + 20 + 1 + 20 + 2 + 4 + 16) - (1 + 8 + 8 + 2)

const portableStreamPayload = 1200 - (1 + 20 + 4 + 16) - (1 + 8 + 8 + 2)

type streamState struct {
	priority           streamPriority
	connectionBlocked  bool
	blockedLimit       uint64
	blockedNotified    bool
	onReceiveClosed    func(error)
	onReceiveFinalSize func(uint64)
	receiveTerminal    error
	onSendClosed       func(error)
	sendTerminal       error
	resetError         *StreamError
	onRelease          func(error, error) // opt-in automatic cleanup; callback runs on the owner
	// watcher, when set (WatchStream), receives every one of the callbacks
	// above as one interface, rather than a closure each.
	watcher                                StreamWatcher
	watchReceive, watchSend, finalNotified bool
	creditReleased                         bool

	accepted bool
	// prepared: handed to a handle for AcceptStream (PrepareAccept), which
	// may watch it before it's accepted. Only accepted streams release.
	prepared               bool
	readCanceled           *StreamError
	readTerminal           error
	readSeen               uint64 // bytes read already accounted for window growth (read_credit.go)
	resetQueued, finQueued bool
	partialReset           *wire.ResetStreamAtFrame
	resetReserved          bool
	reliableBoundary       uint64
	outstandingData        int
	send                   *stream.Send
	receive                *stream.Receive
	window                 uint64
	windowSample           receiveWindowSample
	gapGrowAt              uint64 // bytes read at which growWindowsInGap may grow window again
}
type streamSet struct {
	// The STREAM and DATAGRAM data the peer has sent since path zero's next
	// packet was peerRoundPN, and what that packet was when it last sent in
	// bulk (notePeerData).
	peerRoundData       uint64
	peerRoundPN         uint64
	peerBulk            bool
	peerBulkPN          uint64
	peerData            bool
	peerDataPN          uint64
	priorityCursor      [16]streamPriorityCursor
	dataBlockedCount    int
	dataBlockedNotified bool
	blockedLimits       [2]struct {
		limit    uint64
		notified bool
	}
	window         uint64
	windowSample   receiveWindowSample
	gapGrowAt      uint64 // as streamState.gapGrowAt, for the connection window
	peerLimits     wire.EarlyLimits
	havePeerLimits bool
	closed         stream.Closed
	partialClosed  *partialResetHistory
	// Released peer streams whose credit awaits ReleaseStreamCredit. Each entry
	// holds one unreturned credit, so the peer's stream limit bounds the set.
	creditWithheld map[uint64]struct{}
	// creditOwed counts released peer streams, bidirectional then
	// unidirectional, whose credit no MAX_STREAMS frame has sent yet
	// (advertiseStreamCredit).
	creditOwed [2]uint64
	// creditDueAt is when owed credit must be sent; zero if none is owed.
	creditDueAt time.Time
	// peerBlocked is the highest limit, per direction, a STREAMS_BLOCKED frame
	// from the peer said it reached: streams it opened, sent on or not.
	peerBlocked [2]uint64
	ids         *stream.IDs
	receive     *stream.Flow
	send        *stream.SendFlow
	objects     map[uint64]*streamState
}

func (c *Conn) initStreams() {
	p := c.config.Parameters
	ids, _ := stream.NewIDs(c.config.Server, p.InitialMaxStreamsBidi, p.InitialMaxStreamsUni, 0, 0)
	receive, _ := stream.NewFlow(p.InitialMaxData)
	send, _ := stream.NewSendFlow(0)
	c.streams = streamSet{window: p.InitialMaxData, ids: ids, receive: receive, send: send, objects: make(map[uint64]*streamState)}
	c.publishReadTargets(nil)
}
func (c *Conn) getStream(id uint64) (*streamState, error) { return c.getStreamWith(id, nil) }

// getStreamWith is getStream, adopting recv, when not nil, as a new stream's
// receive state (OpenClaimedStream).
// installWakeBatch makes b the batch c's streams defer their readers'
// wakes to during a receive burst, streams already open included: a
// connection a runtime adopts can have them.
func (c *Conn) installWakeBatch(b *stream.WakeBatch) {
	c.config.wakes = b
	for _, s := range c.streams.objects {
		if s.receive != nil {
			s.receive.SetWakeBatch(b)
		}
	}
}

func (c *Conn) getStreamWith(id uint64, recv *stream.Receive) (*streamState, error) {
	if s := c.streams.objects[id]; s != nil {
		return s, nil
	}
	if !c.streams.havePeerLimits {
		return nil, stream.ErrWouldBlock
	}
	local := id&1 == 0
	if c.config.Server {
		local = !local
	}
	uni := id&2 != 0
	s := &streamState{priority: streamPriority{3, true}}
	p := c.config.Parameters
	if !uni || !local {
		limit := p.InitialMaxStreamDataBidiRemote
		if local {
			limit = p.InitialMaxStreamDataBidiLocal
		}
		if uni {
			limit = p.InitialMaxStreamDataUni
		}
		if recv != nil {
			s.receive = recv
		} else {
			s.receive, _ = stream.NewReceive(c.streams.receive, max(1, int(limit)), limit)
		}
		s.window = limit
		s.receive.SetNudge(creditNudgeAt(limit, limit))
		if c.config.wakes != nil {
			s.receive.SetWakeBatch(c.config.wakes)
		}
	}
	if !uni || local {
		limit := peerStreamSendLimit(c.streams.peerLimits, local, uni)
		s.send, _ = stream.NewSend(id, limit, c.streams.send)
	}
	c.streams.objects[id] = s
	return s, nil
}
func (c *Conn) OpenStream(uni bool) (uint64, error) { return c.openStream(uni, nil) }

// OpenClaimedStream opens the next local stream as OpenStream does, adopting
// recv (from NewClaimedReceive) as its receive state when the stream has one.
func (c *Conn) OpenClaimedStream(uni bool, recv *stream.Receive) (uint64, error) {
	return c.openStream(uni, recv)
}

func (c *Conn) openStream(uni bool, recv *stream.Receive) (uint64, error) {
	if err := c.check(); err != nil {
		return 0, err
	}
	if !c.complete && !c.sendingEarly() && !c.serverApplicationReady() {
		return 0, stream.ErrWouldBlock
	}
	id, err := c.streams.ids.NextOpen(uni)
	if err != nil {
		if errors.Is(err, stream.ErrWouldBlock) {
			if signalErr := c.notifyStreamsBlocked(uni); signalErr != nil {
				return 0, signalErr
			}
		}
		return 0, err
	}
	s, err := c.getStreamWith(id, recv)
	if err != nil {
		return 0, err
	}
	if _, err := c.streams.ids.Open(uni); err != nil {
		return 0, c.fail(err)
	}
	s.accepted = true
	return id, nil
}
func (c *Conn) AcceptStream(uni bool) (uint64, error) {
	if err := c.check(); err != nil {
		return 0, err
	}
	id, err := c.streams.ids.NextAccept(uni)
	if err != nil {
		return 0, err
	}
	return id, c.AcceptPrepared(uni, id)
}

// PrepareAccept returns the ID and receive state of the pending peer stream
// k places after the next one to accept, creating its state, without
// accepting it: the application can take it from a queue before the owner
// accepts it (AcceptPrepared), and until then it holds its stream-count
// credit and can't be released, as an unaccepted stream can't. It returns
// stream.ErrWouldBlock when no more than k streams are pending.
func (c *Conn) PrepareAccept(uni bool, k uint64) (uint64, *stream.Receive, error) {
	if err := c.check(); err != nil {
		return 0, nil, err
	}
	if c.streams.ids.Pending(uni) <= k {
		return 0, nil, stream.ErrWouldBlock
	}
	next, err := c.streams.ids.NextAccept(uni)
	if err != nil {
		return 0, nil, err
	}
	id := next + 4*k
	s, err := c.getStream(id)
	if err != nil {
		return 0, nil, err
	}
	// Handed to the application's handle, which attaches watchers now, so
	// the stream's events reach its contexts as they happen; accepting it,
	// which lets it be released, waits for AcceptPrepared.
	s.prepared = true
	return id, s.receive, nil
}

// Unprepare takes back a prepared stream the application never took, so
// teardown doesn't keep its buffer for a reader that can't come. Owner only.
func (c *Conn) Unprepare(id uint64) {
	if s := c.streams.objects[id]; s != nil && !s.accepted {
		s.prepared = false
	}
}

// AcceptPrepared accepts stream id, which must be the next pending one:
// streams are accepted in order, prepared or not.
func (c *Conn) AcceptPrepared(uni bool, id uint64) error {
	if err := c.check(); err != nil {
		return err
	}
	next, err := c.streams.ids.NextAccept(uni)
	if err != nil {
		return err
	}
	if next != id {
		return fmt.Errorf("quic: accepting stream %d, but %d is next", id, next)
	}
	s, err := c.getStream(id)
	if err != nil {
		return err
	}
	if _, err := c.streams.ids.Accept(uni); err != nil {
		return c.fail(err)
	}
	s.accepted = true
	// Its watchers, attached when it was prepared, may already wait on its
	// release: a stream the peer finished, or the application read, goes now.
	return c.autoReleaseStream(id)
}

// SetOnAcceptable sets f to run on the owner whenever the peer opens a
// stream the application can accept, with its direction, and for both
// directions when early data is rejected and when the connection ends
// (Ended); nil clears it.
func (c *Conn) SetOnAcceptable(f func(uni bool)) { c.onAcceptable = f }

// WriteStream commits at most one bounded frame to reliable output. Partial
// writes must be retried by the caller; fin applies only to the final fragment.
func (c *Conn) WriteStream(id uint64, data []byte, fin bool) (int, error) {
	return c.writeStream(id, data, fin, nil, true)
}

var ErrWriteLimitReached = errors.New("write limit reached")

// WriteStreamWithLimit applies external credit only to newly admitted bytes.
// The callback runs on the owner and must not block or call connection methods.
func (c *Conn) WriteStreamWithLimit(id uint64, data []byte, limiter func(int) int) (int, error) {
	return c.writeStream(id, data, false, limiter, true)
}

// SendError reports why stream id's send side can no longer be written, or nil
// while it can. It changes nothing.
func (c *Conn) SendError(id uint64) error {
	if err := c.check(); err != nil {
		return err
	}
	s := c.streams.objects[id]
	if s == nil || s.send == nil {
		return stream.ErrStreamState
	}
	if s.sendTerminal != nil {
		if s.sendTerminal == context.Canceled {
			return stream.ErrSendClosed
		}
		return s.sendTerminal
	}
	return nil
}

// writeStream commits data to stream id. With extend, a write that fits the
// stream's unsent tail frame grows it (extendQueuedStream) instead of queueing
// a frame of its own.
func (c *Conn) writeStream(id uint64, data []byte, fin bool, limiter func(int) int, extend bool) (int, error) {
	if err := c.SendError(id); err != nil {
		return 0, err
	}
	s := c.streams.objects[id]
	if len(data) > 0 {
		streamBlocked := s.send.Offset() == s.send.Limit()
		connectionBlocked := c.streams.send.Used() == c.streams.send.Limit()
		if streamBlocked {
			if err := c.notifyStreamDataBlocked(id, s); err != nil {
				return 0, err
			}
		}
		if connectionBlocked {
			if err := c.notifyDataBlocked(s); err != nil {
				return 0, err
			}
		}
		if streamBlocked || connectionBlocked {
			return 0, stream.ErrWouldBlock
		}
		if !c.admittedWhole && c.queuedFrames() >= maxQueuedFrames {
			return 0, stream.ErrWouldBlock
		}
	}
	payloadLimit := portableStreamPayload
	if c.complete && c.multipath == nil {
		payloadLimit += c.basePacketPayloadLimit() - minimumQUICMTU
	}
	if c.sendingEarly() {
		payloadLimit = portableEarlyStreamPayload
	} // Worst-case 0-RTT header and STREAM encodings.
	if c.multipath != nil && c.confirmed {
		if path, ok := c.applicationEnqueuePath(); ok {
			payloadLimit = c.streamPayloadLimit(path, id, s.send.Offset())
		}
	}
	reserve := 0
	// A resumed server may enable support that was absent from the ticket.
	// Reserve for early writes too, so later boundary selection stays reliable.
	if !s.resetReserved && (c.peerResetCapability() || c.sendingEarly()) {
		reserve = partialResetControlCharge
	}
	offered := min(len(data), payloadLimit)
	if offered+32+streamSplitReservation(offered)+reserve > c.availableStreamBytes() {
		// A portable partial write can still make progress without fragment
		// reservations when the larger admission would exceed the queue limit.
		payloadLimit = min(payloadLimit, portableStreamPayload)
		offered = min(len(data), payloadLimit)
	}
	if offered+32+streamSplitReservation(offered)+reserve > c.availableStreamBytes() {
		return 0, stream.ErrWouldBlock
	}
	limited := false
	if limiter != nil && len(data) > 0 {
		if c.multipath != nil && c.confirmed {
			if _, ok := c.survivingPath(^uint64(0)); !ok {
				return 0, c.fail(&TransportError{Code: 0x10, Reason: "no viable path for application output"})
			}
		}
		maximum := int(min(uint64(offered), s.send.Limit()-s.send.Offset(), c.streams.send.Limit()-c.streams.send.Used()))
		allowed := max(0, min(maximum, limiter(maximum)))
		limited = allowed < maximum
		if allowed == 0 {
			return 0, ErrWriteLimitReached
		}
		data = data[:allowed]
		offered = allowed
	}
	if n, extended, err := c.extendQueuedStreamIf(extend, id, s, data, fin, payloadLimit); extended || err != nil {
		if err != nil {
			return n, err
		}
		if reserve != 0 {
			s.resetReserved = true
			c.reservedResetBytes += reserve
		}
		if limited {
			return n, ErrWriteLimitReached
		}
		return n, nil
	}
	storage := c.takeSendBuffer(offered)
	frame, n, err := s.send.WriteBuffer(data, fin, payloadLimit, storage)
	if err != nil {
		c.putSendBuffer(storage)
		return 0, err
	}
	if err := c.enqueue(applicationSpace, frame, n+32+streamSplitReservation(n)); err != nil {
		return n, err
	}
	if reserve != 0 {
		s.resetReserved = true
		c.reservedResetBytes += reserve
	}
	s.outstandingData++
	s.finQueued = frame.Fin
	if frame.Fin {
		c.retireStreamDataBlocked(id)
		c.releaseConnectionBlocked(s)
		s.closeSend(context.Canceled)
	}
	if limited {
		return n, ErrWriteLimitReached
	}
	return n, nil
}
func (c *Conn) ReadStream(id uint64, dst []byte) (int, error) {
	return c.ReadStreamAt(id, dst, time.Now())
}

// ReadStreamAt supplies the consumption timestamp for deterministic engines.
func (c *Conn) ReadStreamAt(id uint64, dst []byte, now time.Time) (int, error) {
	if s := c.completedReads[id]; s != nil {
		n, err := s.receive.Read(dst)
		err = receiveStreamError(id, err)
		if err != nil && !errors.Is(err, stream.ErrWouldBlock) {
			delete(c.completedReads, id)
			if s.releaseWatched() {
				s.notifyRelease(err)
			}
		}
		return n, err
	}
	if err := c.check(); err != nil {
		return 0, err
	}
	s := c.streams.objects[id]
	if s == nil || s.receive == nil {
		return 0, stream.ErrStreamState
	}
	if s.readTerminal != nil {
		return 0, s.readTerminal
	}
	n, err := s.receive.Read(dst)
	err = receiveStreamError(id, err)
	if err != nil && !errors.Is(err, stream.ErrWouldBlock) {
		s.readTerminal = err
	}
	if n > 0 {
		s.readSeen = s.receive.Consumed() // accounted here, not again by processReads
		if growthErr := c.growReceiveWindows(s, n, now); growthErr != nil {
			return n, c.fail(growthErr)
		}
		if updateErr := c.updateReceiveCredit(id, s); updateErr != nil {
			return n, updateErr
		}
	}
	if releaseErr := c.autoReleaseStream(id); releaseErr != nil {
		return n, releaseErr
	}
	return n, err
}
func (c *Conn) streamFailure(f wire.Frame, err error) error {
	code := uint64(0xa)
	switch {
	case errors.Is(err, stream.ErrFlowControl):
		code = 3
	case errors.Is(err, stream.ErrStreamLimit):
		code = 4
	case errors.Is(err, stream.ErrStreamState):
		code = 5
	case errors.Is(err, stream.ErrFinalSize):
		code = 6
	}
	return c.fail(&TransportError{Code: code, FrameType: f.Type(), Reason: err.Error()})
}
func (c *Conn) handleStreamFrame(f wire.Frame) error {
	var id uint64
	receive := true
	switch v := f.(type) {
	case wire.StreamFrame:
		id = v.StreamID
	case wire.ResetStreamFrame:
		id = v.StreamID
	case wire.ResetStreamAtFrame:
		id = v.StreamID
	case wire.StreamDataBlockedFrame:
		id = v.StreamID
	case wire.MaxStreamDataFrame:
		id = v.StreamID
		receive = false
	case wire.StopSendingFrame:
		id = v.StreamID
		receive = false
	case wire.MaxDataFrame:
		return c.updateConnectionSendLimit(v.Maximum)
	case wire.MaxStreamsFrame:
		return c.updateSendStreamLimit(v.Unidirectional, v.Maximum)
	case wire.StreamsBlockedFrame:
		d := streamDirection(v.Unidirectional)
		c.streams.peerBlocked[d] = max(c.streams.peerBlocked[d], v.Limit)
		return c.advertiseStreamCredit(v.Unidirectional, false)
	case wire.DataBlockedFrame:
		return nil
	default:
		return ErrUnsupportedFrame
	}
	return c.applyStreamFrame(id, receive, f, nil)
}

// handleStreamData is handleStreamFrame for a STREAM frame held unboxed
// (pathPacket.streams): data stays out of a Frame, which would move it to the
// heap, except on the error and closed-stream paths.
func (c *Conn) handleStreamData(data *wire.StreamFrame) error {
	return c.applyStreamFrame(data.StreamID, true, nil, data)
}

// streamFrameOf is the frame applyStreamFrame was given, boxing data only
// when f is nil and a path needs a Frame.
func streamFrameOf(f wire.Frame, data *wire.StreamFrame) wire.Frame {
	if f != nil {
		return f
	}
	return *data
}

// applyStreamFrame applies a frame for stream id (receive: one the peer
// sends on it): f, or, when f is nil, the STREAM frame data.
func (c *Conn) applyStreamFrame(id uint64, receive bool, f wire.Frame, data *wire.StreamFrame) error {
	if data != nil {
		c.notePeerData(len(data.Data))
	} else if v, ok := f.(wire.StreamFrame); ok {
		c.notePeerData(len(v.Data))
	}
	peerUni := id&2 != 0
	opened := c.streams.ids.PeerOpened(peerUni)
	if err := c.streams.ids.Observe(id, receive); err != nil {
		return c.streamFailure(streamFrameOf(f, data), err)
	}
	// Published once the frame has been applied (below): an acceptor must
	// not get a stream whose opening frame then fails the connection.
	newlyAcceptable := c.onAcceptable != nil && c.streams.ids.PeerOpened(peerUni) > opened
	// A stream the peer opened uses up credit, which can make owed credit due.
	if c.streams.creditOwed != [2]uint64{} {
		if err := c.advertiseStreamCredit(id&2 != 0, false); err != nil {
			return err
		}
	}
	if c.streams.closed.Contains(id) {
		if err := c.streams.partialClosed.validate(id, streamFrameOf(f, data)); err != nil {
			return c.streamFailure(streamFrameOf(f, data), err)
		}
		return nil
	}
	s, err := c.getStream(id)
	if err != nil {
		return c.streamFailure(streamFrameOf(f, data), err)
	}
	// pushed is the receive side's state after a STREAM frame, read with
	// the push, so the checks below needn't take its lock again.
	var pushed stream.PushedState
	if data != nil {
		pushed, err = s.receive.PushState(data.Offset, data.Data, data.Fin)
	}
	switch v := f.(type) {
	case wire.StreamFrame:
		pushed, err = s.receive.PushState(v.Offset, v.Data, v.Fin)
	case wire.ResetStreamFrame:
		err = s.receive.Reset(v.FinalSize, v.ErrorCode)
	case wire.ResetStreamAtFrame:
		err = s.receive.ResetAt(v.FinalSize, v.ReliableSize, v.ErrorCode)
	case wire.MaxStreamDataFrame:
		err = c.updateStreamSendLimit(id, s, v.Maximum)
	case wire.StopSendingFrame:
		err = c.cancelWrite(id, v.ErrorCode, true)
	}
	if err != nil {
		return c.streamFailure(streamFrameOf(f, data), err)
	}
	if pushed.HeldUp > 0 {
		if err := c.growWindowsInGap(id, s, pushed); err != nil {
			return err
		}
	}
	// The final size and a reset change only here, on the owner. Reading
	// moves data from buffered to read without changing how much arrived, so
	// what the callbacks below do can't change completeness either. After a
	// reset PushedState isn't Exact, and the stream is asked again.
	final, known, complete, exact := uint64(0), false, false, pushed.Exact
	if s.receive != nil {
		if exact {
			final, known, complete = pushed.Final, pushed.FinalKnown, pushed.Complete
		} else {
			final, known = s.receive.FinalSize()
		}
	}
	if known {
		// No MAX_STREAM_DATA follows a known final size.
		s.receive.SetNudge(math.MaxUint64)
	}
	if known && s.watcher != nil && s.watchReceive && !s.finalNotified {
		s.finalNotified = true
		s.watcher.ReceiveFinalSize(final)
	}
	if known && s.onReceiveFinalSize != nil {
		notify := s.onReceiveFinalSize
		s.onReceiveFinalSize = nil
		notify(final)
	}
	if !exact && s.receive != nil {
		complete = s.receive.Complete()
	}
	if complete {
		s.closeReceive(receiveStreamError(id, s.receive.TerminalError()))
		c.retireStreamStop(id)
		if s.readCanceled != nil {
			s.receive.DiscardComplete()
			if err := c.updateReceiveCredit(id, s); err != nil {
				return err
			}
		}
	}
	switch f.(type) {
	case wire.ResetStreamFrame, wire.ResetStreamAtFrame:
		if err := c.updateReceiveCredit(id, s); err != nil {
			return err
		}
	}
	if err := c.autoReleaseStream(id); err != nil {
		return err
	}
	if newlyAcceptable {
		c.onAcceptable(peerUni)
	}
	return nil
}

func creditTarget(consumed, window uint64) uint64 {
	return consumed + min(window, wire.MaxVarint-consumed)
}
func (c *Conn) updateReceiveCredit(id uint64, s *streamState) error {
	if err := c.advertiseStreamWindow(id, s, max(1, s.window/2)); err != nil {
		return err
	}
	return c.updateConnectionReceiveCredit(s)
}

// advertiseStreamWindow advertises stream id's window if that is least or more
// beyond the credit it has.
func (c *Conn) advertiseStreamWindow(id uint64, s *streamState, least uint64) error {
	if _, final := s.receive.FinalSize(); !final {
		target := creditTarget(s.receive.Offset(), s.window)
		if target-s.receive.Limit() >= least {
			if err := c.queueCredit(wire.MaxStreamDataFrame{StreamID: id, Maximum: target}); err != nil {
				return err
			}
			if err := s.receive.SetLimit(target); err != nil {
				return c.fail(err)
			}
		}
	}
	return nil
}

// updateConnectionReceiveCredit is updateReceiveCredit's connection half,
// then republishes the read targets (s's too, when not nil).
func (c *Conn) updateConnectionReceiveCredit(s *streamState) error {
	return c.advertiseConnectionWindow(s, max(1, c.connectionReceiveWindow()/2))
}

func (c *Conn) connectionReceiveWindow() uint64 {
	if c.streams.window == 0 {
		return c.config.Parameters.InitialMaxData
	}
	return c.streams.window
}

// advertiseConnectionWindow is updateConnectionReceiveCredit for a window that is
// least or more beyond the credit advertised.
func (c *Conn) advertiseConnectionWindow(s *streamState, least uint64) error {
	flow := c.streams.receive
	target := creditTarget(flow.Consumed(), c.connectionReceiveWindow())
	if target-flow.Limit() >= least {
		if err := c.queueCredit(wire.MaxDataFrame{Maximum: target}); err != nil {
			return err
		}
		if err := flow.SetLimit(target); err != nil {
			return c.fail(err)
		}
	}
	c.publishReadTargets(s)
	return nil
}

// A newer absolute credit limit supersedes older reliable updates. Retiring
// those frame items does not remove their transmissions from flight accounting.
func (c *Conn) queueCredit(frame wire.Frame) error {
	same := func(old wire.Frame) bool {
		switch fresh := frame.(type) {
		case wire.MaxDataFrame:
			_, ok := old.(wire.MaxDataFrame)
			return ok
		case wire.MaxStreamsFrame:
			prior, ok := old.(wire.MaxStreamsFrame)
			return ok && prior.Unidirectional == fresh.Unidirectional
		case wire.MaxStreamDataFrame:
			prior, ok := old.(wire.MaxStreamDataFrame)
			return ok && prior.StreamID == fresh.StreamID
		}
		return false
	}
	c.retireFrames(same)
	return c.enqueue(applicationSpace, frame, 32)
}
func (c *Conn) retireFrames(same func(wire.Frame) bool) {
	if c.multipath != nil && c.confirmed {
		for _, state := range c.multipath.all() {
			if state.application != nil {
				c.retirePathFrames(state.application.space, same)
			}
		}
		return
	}
	c.retirePathFrames(&c.spaces[applicationSpace], same)
}
func (c *Conn) retirePathFrames(space *numberSpace, same func(wire.Frame) bool) {
	retire := func(item *sendItem) {
		if !item.acked && same(item.frame) {
			c.unqueue(retireSendItem(item))
		}
	}
	for _, item := range space.queue {
		retire(item)
	}
	for pn, item := range space.sent.all() {
		retire(item)
		if item.acked {
			space.sent.remove(pn)
		}
	}
	queue := space.queue[:0]
	for _, item := range space.queue {
		if !item.acked {
			queue = append(queue, item)
		}
	}
	clear(space.queue[len(queue):])
	space.queue = queue
	space.uniformTail = nil // reordered: choose afresh (prioritizeStreams)
}

func (c *Conn) extendQueuedStreamIf(extend bool, id uint64, s *streamState, data []byte, fin bool, payloadLimit int) (int, bool, error) {
	if !extend {
		return 0, false, nil
	}
	return c.extendQueuedStream(id, s, data, fin, payloadLimit)
}

// extendQueuedStream appends a whole write to the stream's STREAM frame at the
// tail of the send queue, when that frame is unsent, ends where the stream's
// output does and has room for all of it, instead of queueing another frame.
// The engine sends one queued frame per packet, so without this a small header
// write, the body after it and a Close's FIN each took a packet of their own
// once anything held them back from going out one by one (docs/ASYNC_WRITES.md).
// It takes the write whole or not at all, so callers see the same result as a
// new frame would give, and reports whether it did. Multipath connections
// and frames that would outgrow one portable packet keep the normal path.
func (c *Conn) extendQueuedStream(id uint64, s *streamState, data []byte, fin bool, payloadLimit int) (int, bool, error) {
	// An empty write without FIN adds nothing to a frame; the normal path gives
	// it its usual result (ErrWouldBlock) without touching the connection.
	if c.multipath != nil || len(data) == 0 && !fin {
		return 0, false, nil
	}
	space := &c.spaces[applicationSpace]
	if len(space.queue) == 0 {
		return 0, false, nil
	}
	item := space.queue[len(space.queue)-1]
	tail, ok := item.frame.(wire.StreamFrame)
	if !ok || tail.StreamID != id || tail.Fin || !item.queued || item.transmitted || item.acked || item.delivery != nil {
		return 0, false, nil
	}
	if tail.Offset+uint64(len(tail.Data)) != s.send.Offset() {
		return 0, false, nil
	}
	need := len(tail.Data) + len(data)
	if need > min(payloadLimit, portableStreamPayload) {
		return 0, false, nil
	}
	if uint64(len(data)) > min(s.send.Limit()-s.send.Offset(), c.streams.send.Limit()-c.streams.send.Used()) {
		return 0, false, nil // Credit for part of it only: let the normal path decide.
	}
	buffer := tail.Data
	if cap(buffer) < need {
		buffer = c.takeSendBuffer(need)
		if cap(buffer) < need {
			buffer = make([]byte, 0, need)
		}
		buffer = append(buffer[:0], tail.Data...)
	}
	added, n, err := s.send.WriteBuffer(data, fin, max(len(data), 1), buffer[len(tail.Data):len(tail.Data)])
	if err == nil && n != len(data) {
		err = errors.New("quic: partial stream extension")
	}
	if err != nil {
		// Credit and room were checked above, so this means engine state is
		// inconsistent: fail the connection rather than send a corrupt frame.
		return 0, true, c.fail(err)
	}
	if cap(tail.Data) < need {
		c.putSendBuffer(tail.Data)
	}
	tail.Data = buffer[:need]
	tail.Fin = added.Fin
	item.frame = tail
	item.bytes += n
	c.queuedBytes += n
	s.finQueued = tail.Fin
	if tail.Fin {
		c.retireStreamDataBlocked(id)
		c.releaseConnectionBlocked(s)
		s.closeSend(context.Canceled)
	}
	return n, true, nil
}

// handedOut reports whether the application has, or is being handed, a
// handle on s: it may watch it and read it, but releases it only once
// accepted.
func (s *streamState) handedOut() bool { return s.accepted || s.prepared }
