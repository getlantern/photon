package transport

import (
	"github.com/getlantern/photon/internal/wire"
	"time"
)

// receiveMigrationCIDControl applies connection-wide CID lifecycle information
// from a candidate packet before its tuple is selected and the packet
// recorded, including for a packet that never nominates the tuple. Otherwise
// retirement/replacement can deadlock validation or fallback when all unused
// IDs are consumed. A separate history prevents duplicate candidate packets
// from repeatedly queuing retirement responses, and dispatch skips the CID
// frames already applied here. It reports whether the packet's CID frames have
// been applied, now or before: not if the packet is too old for the history to
// tell, and so left alone.
func (c *Conn) receiveMigrationCIDControl(packet *pathPacket, now time.Time) (bool, error) {
	app := c.multipath.path(packet.pathID).application
	if receivedPacketNumber(app.space.received, packet.number) || app.appliedCandidateControls(packet.number) {
		return true, nil
	}
	if receivedPacketNumber(app.candidateCIDControls, packet.number) {
		return false, nil
	}
	handled := false
	for _, frame := range packet.frames {
		switch frame.(type) {
		case wire.NewConnectionIDFrame, wire.PathNewConnectionIDFrame, wire.RetireConnectionIDFrame, wire.PathRetireConnectionIDFrame:
			handled = true
			control := *packet
			control.receipt = NewPacket
			control.frames = []wire.Frame{frame}
			if err := c.dispatchMultipathPacket(&control, now); err != nil {
				return false, err
			}
		}
	}
	if handled {
		if app.candidateCIDControls == nil {
			app.candidateCIDControls, _ = NewReceived(64)
		}
		_, err := app.candidateCIDControls.Record(packet.number, now)
		return true, err
	}
	return true, nil
}

// appliedCandidateControls reports whether packet pn's CID frames are known to
// have been applied when it arrived on a candidate's tuple. Packets below the
// history's floor aren't: a second time those frames change nothing, or at
// most repeat a RETIRE, but skipping frames never applied would lose them once
// the packet is acknowledged.
func (a *pathApplication) appliedCandidateControls(pn uint64) bool {
	r := a.candidateCIDControls
	return r != nil && pn >= r.floor && receivedPacketNumber(r, pn)
}
