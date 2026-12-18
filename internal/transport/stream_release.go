package transport

import (
	"errors"
	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/wire"
	"io"
	"time"
)

// ReleaseStream relinquishes the application's stream object after both sides
// terminate. It is explicit so unaccepted or unread data cannot disappear.
// Late peer frames for released IDs are ignored, without recreating buffers or
// charging flow credit twice. Partial-reset final/error validation is retained
// for a bounded set of recently released streams; other metadata ends at release.
func (c *Conn) ReleaseStream(id uint64) error {
	// Completed receive storage outlives the connection; reading it to its
	// end releases it (CompleteRead).
	if s := c.completedReads[id]; s != nil && !s.receive.Drained() {
		return stream.ErrWouldBlock
	}
	if err := c.check(); err != nil {
		if c.CompleteRead(id) {
			return nil
		}
		return err
	}
	if c.streams.closed.Contains(id) {
		return nil
	}
	s := c.streams.objects[id]
	if s == nil {
		return stream.ErrStreamState
	}
	if !s.accepted || (s.send != nil && !s.send.Complete()) || (s.receive != nil && !s.receive.Drained()) {
		return stream.ErrWouldBlock
	}
	if err := c.streams.closed.Add(id); err != nil {
		return c.fail(err)
	}
	c.retireFrames(func(f wire.Frame) bool {
		switch v := f.(type) {
		case wire.StopSendingFrame:
			return v.StreamID == id
		case wire.MaxStreamDataFrame:
			return v.StreamID == id
		}
		return false
	})
	if s.releaseWatched() {
		var terminal error
		if s.receive != nil {
			terminal = io.EOF
			if s.readTerminal != nil {
				terminal = s.readTerminal
			} else if _, err := s.receive.Read(nil); err != nil {
				terminal = receiveStreamError(id, err)
			}
		}
		s.notifyRelease(terminal)
	}
	if s.receive != nil {
		if final, code, ok := s.receive.PartialResetInfo(); ok {
			if c.streams.partialClosed == nil {
				c.streams.partialClosed = new(partialResetHistory)
			}
			c.streams.partialClosed.add(id, final, code)
		}
	}
	c.releaseResetReservation(s)
	delete(c.streams.objects, id)
	local := (id&1 == 0) != c.config.Server
	if local {
		return nil
	}
	if c.config.RequireStreamCreditRelease && !s.creditReleased {
		if c.streams.creditWithheld == nil {
			c.streams.creditWithheld = make(map[uint64]struct{})
		}
		c.streams.creditWithheld[id] = struct{}{}
		return nil
	}
	return c.grantStreamCredit(id&2 != 0)
}

// grantStreamCredit returns a released peer stream's credit. It is owed until
// advertiseStreamCredit sends it, ackDelay after the release at the latest.
// A release carries no time, being an API call or deep in frame handling, so
// the deadline counts from the connection's last activity, the latest time
// its caller's clock gave it.
func (c *Conn) grantStreamCredit(uni bool) error {
	c.streams.creditOwed[streamDirection(uni)]++
	if c.streams.creditDueAt.IsZero() {
		if c.idle.last.IsZero() {
			return c.advertiseStreamCredit(uni, true)
		}
		c.streams.creditDueAt = c.idle.last.Add(c.ackDelay())
	}
	return c.advertiseStreamCredit(uni, false)
}

// advertiseStreamCredit sends the owed credit in one MAX_STREAMS frame, rather
// than a frame per released stream: a frame per stream cost a request-response
// exchange an extra datagram, sent ahead of the response, since the request
// acknowledges the previous response and so releases the previous stream.
//
// Credit goes once due (expireStreamCredit forces it, ackDelay after the first
// release that owed it, as a delayed ACK waits), or sooner once the peer's
// unused credit is at most half the initial limit, as Chromium's QUIC sends
// it. Released streams, streams the peer opens and its STREAMS_BLOCKED frames
// all check. The peer's use is the streams it has sent on, or the limit a
// STREAMS_BLOCKED frame says it reached, if more: a peer can open streams
// without sending on them, so the deadline, not its STREAMS_BLOCKED frame,
// bounds how long such a peer can wait (RFC 9000 section 4.6).
func (c *Conn) advertiseStreamCredit(uni, force bool) error {
	d := streamDirection(uni)
	owed := c.streams.creditOwed[d]
	if owed == 0 {
		return nil
	}
	window := c.config.Parameters.InitialMaxStreamsBidi
	if uni {
		window = c.config.Parameters.InitialMaxStreamsUni
	}
	limit := c.streams.ids.ReceiveLimit(uni)
	used := min(max(c.streams.ids.PeerOpened(uni), c.streams.peerBlocked[d]), limit)
	if !force && limit-used > window/2 {
		return nil
	}
	if next := min(limit+owed, stream.MaxStreams); next != limit {
		if err := c.queueCredit(wire.MaxStreamsFrame{Unidirectional: uni, Maximum: next}); err != nil {
			return err
		}
		if err := c.streams.ids.UpdateReceiveLimit(uni, next); err != nil {
			return c.fail(err)
		}
	}
	c.streams.creditOwed[d] = 0
	if c.streams.creditOwed == [2]uint64{} {
		c.streams.creditDueAt = time.Time{}
	}
	return nil
}

// expireStreamCredit sends all owed stream credit once it is due.
func (c *Conn) expireStreamCredit(now time.Time) error {
	if due := c.streams.creditDueAt; due.IsZero() || now.Before(due) {
		return nil
	}
	for _, uni := range []bool{false, true} {
		if err := c.advertiseStreamCredit(uni, true); err != nil {
			return err
		}
	}
	return nil
}

func streamDirection(uni bool) int {
	if uni {
		return 1
	}
	return 0
}

// RequireStreamCreditRelease reports the immutable per-connection setting.
func (c *Conn) RequireStreamCreditRelease() bool { return c.config.RequireStreamCreditRelease }

// ReleaseStreamCredit records application consent to replace a peer-initiated
// stream. Credit is returned once the stream is also released, in either
// order. It does nothing unless Config.RequireStreamCreditRelease is set, for
// locally initiated streams, and when repeated.
func (c *Conn) ReleaseStreamCredit(id uint64) error {
	if err := c.check(); err != nil {
		return err
	}
	if !c.config.RequireStreamCreditRelease || (id&1 == 0) != c.config.Server {
		return nil
	}
	if s := c.streams.objects[id]; s != nil {
		s.creditReleased = true
		return nil
	}
	if _, ok := c.streams.creditWithheld[id]; !ok {
		return nil
	}
	delete(c.streams.creditWithheld, id)
	return c.grantStreamCredit(id&2 != 0)
}

// AutoReleaseStream enables cleanup after acceptance, receive consumption (or
// cancellation/reset), and send acknowledgement. The callback must not reenter
// the engine. It receives the terminal read error before storage is removed.
func (c *Conn) AutoReleaseStream(id uint64, released func(error)) error {
	if released == nil {
		return c.AutoReleaseStreamWithSendError(id, nil)
	}
	return c.AutoReleaseStreamWithSendError(id, func(readErr, sendErr error) { released(readErr) })
}

// AutoReleaseStreamWithSendError also preserves a reset delivery failure after
// an earlier FIN closed the send context. Both errors are snapshots passed before
// object removal; the callback must not reenter the engine.
func (c *Conn) AutoReleaseStreamWithSendError(id uint64, released func(error, error)) error {
	if err := c.check(); err != nil {
		return err
	}
	s := c.streams.objects[id]
	if s == nil || !s.handedOut() || released == nil || s.releaseWatched() {
		return stream.ErrStreamState
	}
	s.onRelease = released
	return c.autoReleaseStream(id)
}
func (c *Conn) autoReleaseStream(id uint64) error {
	s := c.streams.objects[id]
	if s == nil || !s.releaseWatched() {
		return nil
	}
	// Not yet releasable, on a working connection: ReleaseStream would
	// return ErrWouldBlock, after more lookups, for every frame received.
	if c.err == nil && (!s.accepted || (s.send != nil && !s.send.Complete()) || (s.receive != nil && !s.receive.Drained())) {
		return nil
	}
	err := c.ReleaseStream(id)
	if errors.Is(err, stream.ErrWouldBlock) {
		return nil
	}
	return err
}

func (s *streamState) notifyRelease(readErr error) {
	var sendErr error
	if s.resetError != nil {
		sendErr = s.resetError
	}
	if s.watcher != nil {
		s.watcher.Released(readErr, sendErr)
		return
	}
	s.onRelease(readErr, sendErr)
}

// releaseWatched reports whether s has automatic cleanup enabled, through
// AutoReleaseStream or WatchStream.
func (s *streamState) releaseWatched() bool { return s.onRelease != nil || s.watcher != nil }
