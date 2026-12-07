package transport

import "net/netip"

// maxMTUPairs bounds the address pairs a connection remembers sizes for.
const maxMTUPairs = 8

// mtuPair is the pair of addresses a packet-size estimate belongs to: RFC 9000
// §14.3 keeps one per local and remote IP address, whatever the ports.
type mtuPair struct{ local, remote netip.Addr }

type mtuPairSize struct {
	pair mtuPair
	size int
}

func mtuPairOf(app *pathApplication) (mtuPair, bool) {
	if app == nil || app.network == nil {
		return mtuPair{}, false
	}
	return mtuPair{app.network.local.Addr(), app.network.remote.Addr()}, true
}

// noteMTUConfirmed records the size app's search confirmed for its addresses.
// Another path on them, a migration back to them, or a NAT rebinding that
// keeps them, probes that size first instead of climbing from the minimum.
func (p *pathCIDs) noteMTUConfirmed(app *pathApplication) {
	pair, ok := mtuPairOf(app)
	if p == nil || !ok || app.mtu == nil || app.mtu.confirmed <= minimumQUICMTU {
		return
	}
	for i := range p.mtuPairs {
		if p.mtuPairs[i].pair == pair {
			p.mtuPairs[i].size = app.mtu.confirmed
			return
		}
	}
	if len(p.mtuPairs) == maxMTUPairs {
		copy(p.mtuPairs, p.mtuPairs[1:])
		p.mtuPairs = p.mtuPairs[:maxMTUPairs-1]
	}
	p.mtuPairs = append(p.mtuPairs, mtuPairSize{pair, app.mtu.confirmed})
}

// forgetMTU drops the size recorded for app's addresses after evidence that
// it doesn't fit there: a black hole, or a write the kernel rejected.
func (p *pathCIDs) forgetMTU(app *pathApplication) {
	pair, ok := mtuPairOf(app)
	if p == nil || !ok {
		return
	}
	for i := range p.mtuPairs {
		if p.mtuPairs[i].pair == pair {
			p.mtuPairs = append(p.mtuPairs[:i], p.mtuPairs[i+1:]...)
			return
		}
	}
}

// forgetMTUFrom drops the size recorded for app's addresses if it is size or
// more, after the kernel rejected a search probe of that size.
func (p *pathCIDs) forgetMTUFrom(app *pathApplication, size int) {
	pair, ok := mtuPairOf(app)
	if p == nil || !ok {
		return
	}
	for i := range p.mtuPairs {
		if p.mtuPairs[i].pair == pair {
			if p.mtuPairs[i].size >= size {
				p.mtuPairs = append(p.mtuPairs[:i], p.mtuPairs[i+1:]...)
			}
			return
		}
	}
}

// seedMTU makes the size recorded for app's addresses its search's first
// probe. It is only a probe: a path on the same addresses can take another
// route, so nothing is sent at that size until it is acknowledged here.
func (p *pathCIDs) seedMTU(app *pathApplication) {
	pair, ok := mtuPairOf(app)
	if p == nil || !ok || app.mtu == nil {
		return
	}
	for _, known := range p.mtuPairs {
		if known.pair == pair {
			app.mtu.hint = known.size
			return
		}
	}
}
