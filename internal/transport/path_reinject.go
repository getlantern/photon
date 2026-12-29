package transport

import (
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// nextReinjectedData sends, on path dest, STREAM data still in flight on a
// slower path, once no path has anything else to send: the tail of a
// transfer, or the end of a burst. The copy on the faster path arrives
// first; whichever is acknowledged first completes the data, as when a lost
// packet's data is resent on another path, and the other copy is a
// duplicate the peer discards. Without it, data a slow path took near the
// end arrives last and holds up the transfer however fast the other path
// is. Each source packet is considered once per target (reinjectFrom); packets declared
// lost are skipped, their data having been queued again already, and so are
// ones whose original would arrive before the copy.
func (c *Conn) nextReinjectedData(dest uint64, ids []uint64, now time.Time) ([]byte, error) {
	p := c.multipath
	target := p.path(dest).application
	targetCIDLen := p.path(dest).sendingCIDLen()
	if !c.mayBorrow(dest) || target.space.ackPending || len(target.space.queue) != 0 || !target.sent.RTT.Sampled {
		return nil, nil
	}
	for _, source := range ids {
		if !c.mayLend(source, dest) {
			continue
		}
		app := p.path(source).application
		// Only a faster path's copy can arrive first; this spares scanning
		// the others, which the arrival test below would reject anyway. A
		// source without an RTT sample has only the initial estimate, which
		// would make a fast new path's first flight look late.
		if !app.sent.RTT.Sampled || fasterRTT(&target.sent.RTT, &app.sent.RTT) >= 0 {
			continue
		}
		// A copy sent now arrives about half the target's RTT from now; the
		// original, half the source's after it was sent. Data sent before
		// the copy would arrive first is left to the original for good: as
		// time passes a copy only arrives later, unless the source's RTT
		// rises, and that isn't revisited.
		ahead := now.Add(target.sent.RTT.Smoothed/2 - app.sent.RTT.Smoothed/2)
		s := app.space
		from := app.reinjectCursor(p, dest)
		number, ok := s.sent.first()
		*from = max(*from, s.movedBelow) // moved to another path since (rescueSilentPath)
		if ok && number < *from {
			number, ok = s.sent.after(*from - 1)
		}
		for ; ok; number, ok = s.sent.after(number) {
			if _, lost := s.untracked[number]; lost {
				*from = number + 1
				continue
			}
			if sentAt, tracked := app.sent.SentAt(recovery.Application, number); !tracked || !sentAt.After(ahead) {
				*from = number + 1
				continue
			}
			var candidate *sendItem
			visitSendLeaves(s.sent.get(number), func(item *sendItem) bool {
				// One already reinjected, from a slower path still, has its
				// copy in flight.
				if frame, ok := item.frame.(wire.StreamFrame); ok && !item.queued && !item.reinjected && target.streamFits(targetCIDLen, frame) {
					candidate = item
					return true
				}
				return false
			})
			if candidate == nil {
				*from = number + 1
				continue
			}
			candidate.queued = true
			target.space.appendQueue(candidate)
			packet, err := c.nextPacketOnPath(dest, now)
			if err != nil || packet == nil || (len(target.space.queue) != 0 && target.space.queue[0] == candidate) {
				// Not sent: blocked, or a packet took something else ahead
				// of it. The source packet stays to be considered again.
				candidate.queued = false
				target.space.removeQueued(candidate)
				return packet, err
			}
			target.space.uniformTail = nil
			// It fits the target's payload limit, so the send didn't split it:
			// the candidate is the leaf the ledger holds.
			candidate.reinjected = true
			// A packet still tracked holds the item it was sent with: one
			// split since would have been queued again after a loss, and
			// declared lost. So one reinjection covers it.
			*from = number + 1
			return packet, nil
		}
	}
	return nil, nil
}

type reinjectCursor struct{ dest, from, epoch uint64 }

// reinjectCursor returns where a scan of a's packets for target dest starts,
// dropping the cursors of paths that are gone. A packet passed over because
// its data had a reinjected copy in flight qualifies again once that copy
// or the original is lost, so such a loss (reinjectEpoch) restarts every
// scan.
func (a *pathApplication) reinjectCursor(p *pathCIDs, dest uint64) *uint64 {
	for i := range a.reinjectFrom {
		if cursor := &a.reinjectFrom[i]; cursor.dest == dest {
			if cursor.epoch != p.reinjectEpoch {
				cursor.from, cursor.epoch = 0, p.reinjectEpoch
			}
			return &cursor.from
		}
	}
	kept := a.reinjectFrom[:0]
	for _, cursor := range a.reinjectFrom {
		if _, live := p.paths[cursor.dest]; live {
			kept = append(kept, cursor)
		}
	}
	a.reinjectFrom = append(kept, reinjectCursor{dest: dest, epoch: p.reinjectEpoch})
	return &a.reinjectFrom[len(a.reinjectFrom)-1].from
}
