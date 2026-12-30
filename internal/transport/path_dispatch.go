package transport

import (
	"errors"
	"fmt"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// handleMultipathPacket applies authenticated frames on an already established
// path. Network initiation/validation and path-control response scheduling are
// still separate; the live driver must not enable negotiation until those are
// wired in. Stream state and flow-control credit belong to the connection.
func (c *Conn) handleMultipathPacket(raw []byte, now time.Time) error {
	decoded, err := c.decodeMultipathPacket(raw, now)
	if err != nil || decoded == nil {
		return err
	}
	return c.dispatchMultipathPacket(decoded, now)
}

func (c *Conn) dispatchMultipathPacket(decoded *pathPacket, now time.Time) error {
	return c.dispatchMultipathPacketFrames(decoded, now, false)
}

// A candidate packet's challenges are answered on its own tuple before it is
// recorded (migration_receive.go); challengesHandled skips them here, and the
// packet's other frames get normal dispatch.
func (c *Conn) dispatchMultipathPacketFrames(decoded *pathPacket, now time.Time, challengesHandled bool) error {
	if decoded.receipt != NewPacket {
		return nil
	}
	// A packet of STREAM frames alone (padding aside) needs none of the
	// per-kind handling below.
	for i := range decoded.streams {
		if err := c.handleStreamData(&decoded.streams[i]); err != nil {
			return err
		}
	}
	// A NEW_CONNECTION_ID that revokes a provisional reservation settles
	// sending once the packet's frames are dispatched, so its later frames
	// keep their arrival tuple, and on any error return too. A close a frame
	// attempts before then (a last path's PATH_ABANDON, say) can fail for
	// want of a CID; closeReceiveFailure retries it after this settlement.
	revoked := false
	defer func() {
		if revoked {
			c.settleRevoked(now)
		}
	}()
	for _, frame := range decoded.frames {
		switch f := frame.(type) {
		case wire.StopSendingFrame, wire.StreamFrame, wire.ResetStreamFrame, wire.ResetStreamAtFrame, wire.StreamDataBlockedFrame, wire.MaxStreamDataFrame, wire.MaxDataFrame, wire.MaxStreamsFrame, wire.DataBlockedFrame, wire.StreamsBlockedFrame:
			if err := c.handleStreamFrame(f); err != nil {
				return err
			}
		case wire.NewConnectionIDFrame, wire.PathNewConnectionIDFrame:
			// It can change whether any path can send (a CID), which its
			// recovery timer is armed from.
			c.markArmsStale()
			if receivedPacketNumber(c.multipath.path(decoded.pathID).application.candidateCIDControls, decoded.number) {
				continue
			}
			retire, err := c.multipath.receiveNew(f)
			if err != nil {
				return c.fail(err)
			}
			revoked = true
			if len(retire) > 0 {
				if err := c.checkRetirements(retire[0].PathID, len(retire), f.Type()); err != nil {
					return c.fail(err)
				}
			}
			for _, response := range retire {
				if err := c.queuePathControl(decoded.pathID, response); err != nil {
					if errors.Is(err, errNoPathForControl) {
						err = noCIDLeftError(f.Type())
					}
					return c.fail(err)
				}
			}
			if zero := c.multipath.path(0); zero != nil && c.multipath.abandonment(0) == nil {
				c.syncPeerCID()
			}
		case wire.RetireConnectionIDFrame, wire.PathRetireConnectionIDFrame:
			if receivedPacketNumber(c.multipath.path(decoded.pathID).application.candidateCIDControls, decoded.number) {
				continue
			}
			changed, err := c.multipath.receiveRetire(f, decoded.destinationCID)
			if err != nil {
				return c.fail(err)
			}
			if changed {
				var id uint64
				if f, ok := f.(wire.PathRetireConnectionIDFrame); ok {
					id = f.PathID
				}
				replacements, err := c.multipath.issue(id)
				if err != nil {
					return c.fail(err)
				}
				if len(replacements) > 0 {
					if app := c.multipath.path(id).application; app != nil {
						if held := app.heldMigration(); held != nil {
							held.offerIDs = true
						}
					}
				}
				for _, response := range replacements {
					if err := c.queuePathControl(decoded.pathID, response); err != nil {
						return c.fail(err)
					}
				}
			}
		case wire.PathChallengeFrame:
			if challengesHandled || receivedPacketNumber(c.multipath.path(decoded.pathID).application.candidateChallenges, decoded.number) {
				continue
			}
			if c.multipath.abandonment(decoded.pathID) == nil {
				if err := c.queuePathResponse(decoded.pathID, wire.PathResponseFrame{Data: f.Data}); err != nil {
					return c.fail(err)
				}
			}
		case wire.PathResponseFrame:
			if err := c.receiveMigrationResponse(decoded.pathID, f, now); err != nil {
				return err
			}
			if err := c.handlePathResponseOnPath(decoded.pathID, f, now); err != nil {
				return c.fail(err)
			}
		case wire.PathAbandonFrame:
			maxDelay := time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
			pto := c.retentionPTO(true, maxDelay)
			if state := c.multipath.path(f.PathID); state != nil && state.application != nil {
				pto = state.application.sent.RTT.PTO(true, true, maxDelay, 0)
			}
			if err := c.multipath.validateAbandon(f, now, pto); err != nil {
				return c.fail(err)
			}
			if last, ok := c.survivingPath(^uint64(0)); ok && last == f.PathID {
				if _, other := c.survivingPath(last); !other {
					failure := &TransportError{Code: 0x10, FrameType: f.Type(), Reason: "no viable path after abandonment"}
					c.fail(failure)
					// Cache the final close before retiring the peer CID. No
					// subsequent packet construction may use this path's CIDs.
					if err := c.CloseTransportError(failure.Code, failure.FrameType, failure.Reason, now); err != nil {
						return err
					}
					if _, err := c.multipath.receiveAbandon(f, now, pto); err != nil {
						return err
					}
					return failure
				}
			}
			respond, err := c.multipath.receiveAbandon(f, now, pto)
			if err != nil {
				return c.fail(err)
			}
			// A path above the peer's limit was never open, since our CIDs
			// stop there, and RFC 10069 §4 has the peer close on a frame
			// naming it: the reply is recorded as sent but never queued.
			if respond && f.PathID <= c.multipath.peerMax {
				err := c.queuePathControl(decoded.pathID, wire.PathAbandonFrame{PathID: f.PathID})
				if errors.Is(err, errNoPathForControl) {
					return c.fail(&TransportError{Code: 0x10, FrameType: f.Type(), Reason: "no viable path after abandonment"})
				}
				if err != nil {
					return c.fail(err)
				}
			}
			if respond {
				if _, err := c.multipath.beginAbandon(f.PathID); err != nil {
					return c.fail(err)
				}
			}
			if err := c.evacuatePath(f.PathID); err != nil {
				return c.fail(err)
			}
			c.endPath(f.PathID, &PathAbandonedError{Remote: true, ErrorCode: f.ErrorCode})
			if err := c.refreshPathLimits(); err != nil {
				return c.fail(err)
			}
		case wire.PathStatusFrame:
			if _, err := c.multipath.receiveStatus(f); err != nil {
				return c.fail(err)
			}
		case wire.MaxPathIDFrame:
			if err := c.multipath.updatePeerMaximum(f); err != nil {
				return c.fail(err)
			}
			if err := c.advertiseNewPaths(); err != nil {
				return c.fail(err)
			}
		case wire.PathsBlockedFrame:
			if err := c.multipath.receivePathsBlocked(f); err != nil {
				return c.fail(err)
			}
		case wire.PathCIDsBlockedFrame:
			if err := c.multipath.receivePathCIDsBlocked(f); err != nil {
				return c.fail(err)
			}
			// A retirement already replaces an advertised path's CID, so
			// only a path whose advertisement is pending can be missing them.
			if err := c.advertiseNewPaths(); err != nil {
				return c.fail(err)
			}
		case wire.DatagramFrame:
			c.receiveDatagram(f.Data)
		case wire.AckFrame, wire.PathAckFrame:
			var acknowledgedPath uint64
			if f, ok := f.(wire.PathAckFrame); ok {
				acknowledgedPath = f.PathID
			}
			maxDelay := time.Duration(c.peerParams.MaxAckDelay) * time.Millisecond
			exponent := uint8(c.peerParams.AckDelayExponent)
			state := c.multipath.path(acknowledgedPath)
			limited := true
			if state != nil && state.application != nil {
				app := state.application
				limited = app.sent.BytesInFlight < app.congestion.Window() && !c.pathHasData(acknowledgedPath)
			}
			events, err := c.multipath.receiveReliableACK(f, now, exponent, maxDelay, limited, func(item *sendItem) error {
				if err := c.ackStreamFrame(item.frame); err != nil {
					return err
				}
				c.uncountRetire(item)
				c.unqueue(item.bytes)
				c.recycleStreamItem(item)
				return nil
			})
			c.loss.lost(events.Lost)
			c.loss.recovered(events)
			if err != nil {
				return c.fail(err)
			}
			if state != nil && state.application != nil {
				ack, ok := f.(wire.AckFrame)
				if !ok {
					ack = f.(wire.PathAckFrame).AckFrame
				}
				c.ackRetireRepeats(state.application, ack)
			}
			c.noteKeyPhaseWriteACK(f, now)
			c.recordLost(applicationSpace, events.Lost, false, acknowledgedPath)
			if state != nil && state.application != nil {
				app := state.application
				if c.metricsPath(acknowledgedPath) {
					c.recordMetrics(app.sent.RTT, app.congestion.Window(), app.sent.BytesInFlight)
				}
				c.notePathLoss(acknowledgedPath, app, events.Lost)
				c.armPathRecovery(acknowledgedPath, now)
				if c.wasCutOff {
					c.noteCutOff(now)
				}
			}
			if c.multipath.limitsDeferred {
				if err := c.refreshPathLimits(); err != nil {
					return c.fail(err)
				}
			}
		case wire.NewTokenFrame:
			c.receiveAddressToken(f.Token, now)
		case wire.PingFrame, wire.HandshakeDoneFrame:
			// This entry point requires handshake confirmation.
		case wire.CryptoFrame:
			if err := c.tls.HandleCrypto(levels[applicationSpace], f.Offset, f.Data); err != nil {
				return c.fail(err)
			}
			if err := c.syncTLS(); err != nil {
				return err
			}
		case wire.ConnectionCloseFrame:
			return c.beginDraining(peerCloseError(f), now)
		default:
			return c.fail(fmt.Errorf("%w: multipath 0x%x", ErrUnsupportedFrame, f.Type()))
		}
	}
	// After the packet's ACK, which can end the round trip counted so far.
	if decoded.carriesData() {
		c.notePeerData()
		if err := c.notePathData(decoded.pathID, now); err != nil {
			return c.fail(err)
		}
	}
	return nil
}

// notePathLoss queues path id's lost data again for the outgoing scheduler
// (requeuePathLoss). Shared items already delivered or queued elsewhere are
// not queued again. Loss on an evacuated path says nothing about the
// surviving copies, but its entries stay for late ACKs, which the evacuated
// map serves.
func (c *Conn) notePathLoss(id uint64, app *pathApplication, lost []recovery.Packet) {
	if !app.evacuated {
		c.requeuePathLoss(id, app, lost)
		return
	}
	noteUntracked(app.space, lost)
}

// requeuePathLoss queues path id's lost data again: STREAM data on the path
// new data goes to (applicationEnqueuePath), so that a slow or lossy path's
// losses are repaired at the fastest path's pace rather than its own; other
// frames on path id.
func (c *Conn) requeuePathLoss(id uint64, app *pathApplication, lost []recovery.Packet) {
	if len(lost) == 0 {
		return // nearly every ACK: skip choosing a path
	}
	streams := app.space
	if home, ok := c.applicationEnqueuePath(); ok {
		streams = c.multipath.path(home).application.space
	}
	c.noteReinjectSurvivor(queueLostItemsSplit(app.space, app.space, streams, lost))
}

// noteReinjectSurvivor records a loss that left reinjected data with a single
// copy in flight: that copy can be reinjected again (nextReinjectedData),
// though cursors may have passed it while it was marked.
func (c *Conn) noteReinjectSurvivor(survivor bool) {
	if survivor && c.multipath != nil {
		c.multipath.reinjectEpoch++
	}
}
