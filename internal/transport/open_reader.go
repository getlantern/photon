package transport

import (
	"fmt"
	"sync/atomic"

	"github.com/getlantern/photon/internal/packet"
	"github.com/getlantern/photon/internal/wire"
)

// Scratch prototype of docs/OPEN_ON_READER.md (never merge as is): only an
// owner with exactly one connection, path zero, short headers.

type openSnapshot struct {
	keys     *packet.Keys
	phase    bool
	expected uint64
	cidLen   int
}

type openSlot struct {
	conn *Conn
	snap atomic.Pointer[openSnapshot]
}

// openedResult is a reader's speculative open of a datagram.
type openedResult struct {
	snap   *openSnapshot
	buf    *readBuffer
	raw    *byte // the datagram's first byte, to match it to the owner's
	header []byte
	plain  []byte
	pn     uint64
}

// publishOpen refreshes c's snapshot after an open with the current keys,
// when the keys, the phase or (by 32 packets) the reference have moved.
func (c *Conn) publishOpen(keys *packet.Keys, phase bool, next uint64, cidLen int) {
	slot := c.openSlot
	if slot == nil {
		return
	}
	if s := slot.snap.Load(); s != nil && s.keys == keys && s.phase == phase && s.cidLen == cidLen && next-s.expected < 32 {
		return
	}
	slot.snap.Store(&openSnapshot{keys: keys, phase: phase, expected: next, cidLen: cidLen})
}

// speculativeOpen opens data on the reader with the sole connection's
// snapshot, or reports nothing.
func (s *UDPServer) speculativeOpen(data []byte, scratch *packet.Scratch) openedResult {
	slot := s.soleSlot.Load()
	if slot == nil || len(data) == 0 || data[0]&0x80 != 0 {
		return openedResult{}
	}
	snap := slot.snap.Load()
	if snap == nil || len(data) < 1+snap.cidLen+21 {
		return openedResult{}
	}
	buf := udpReadBuffers.Get().(*readBuffer)
	header, plain, pn, err := snap.keys.OpenIntoScratch(scratch, buf[:0], data, 1+snap.cidLen, snap.expected)
	if err != nil || (header[0]&4 != 0) != snap.phase {
		udpReadBuffers.Put(buf)
		return openedResult{}
	}
	return openedResult{snap: snap, buf: buf, raw: &data[0], header: header, plain: plain, pn: pn}
}

// takeOpened returns the reader's result for raw if it still matches the
// owner's state: the same keys and phase, and the same packet number when
// the owner decodes the truncated one against its own reference.
func (c *Conn) takeOpened(raw []byte, pnOffset int, expected uint64, keys *packet.Keys, phase bool) ([]byte, []byte, uint64, bool) {
	r := &c.pendingOpen
	if r.snap == nil {
		openNone.Add(1)
		return nil, nil, 0, false
	}
	ok := false
	defer func() {
		if ok {
			openHits.Add(1)
		} else {
			openMisses.Add(1)
		}
	}()
	if r.snap == nil || len(raw) == 0 || r.raw != &raw[0] || r.snap.keys != keys || r.snap.phase != phase || pnOffset != 1+r.snap.cidLen {
		return nil, nil, 0, false
	}
	n := int(r.header[0]&3) + 1
	var truncated uint64
	for i := 0; i < n; i++ {
		truncated = truncated<<8 | uint64(r.header[pnOffset+i])
	}
	if pn, err := wire.DecodePacketNumber(truncated, n, expected); err != nil || pn != r.pn {
		return nil, nil, 0, false
	}
	ok = true
	return r.header, r.plain, r.pn, true
}

var openHits, openMisses, openNone atomic.Int64

// OpenStats reports the prototype's hits and misses (scratch).
func OpenStats() string {
	defer func() { openHits.Store(0); openMisses.Store(0); openNone.Store(0) }()
	return fmt.Sprintf("open on reader: hits=%d misses=%d none=%d", openHits.Load(), openMisses.Load(), openNone.Load())
}

func (s *UDPServer) clearPendingOpen(c *Conn) { c.pendingOpen = openedResult{} }
