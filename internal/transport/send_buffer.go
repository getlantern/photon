package transport

import (
	"sync"

	"github.com/getlantern/photon/internal/wire"
)

// The cache of retired payload buffers is owned by the serialized engine. An
// idle connection keeps at most 32 KiB of them. One with stream data still
// queued or in flight keeps up to its busy bound (sendCacheBound): a bulk
// sender's ACKs retire buffers in bursts while its writes take them in
// others, and a cache that absorbs the difference spares every buffer a clear
// and a trip through sharedSendBuffers. The cache shrinks back to the idle
// bound when the last queued byte is acknowledged. Buffers retired past the
// cache go to sharedSendBuffers, which writes that miss the cache draw from.
const maxCachedSendBuffers = 32
const maxCachedSendBufferBytes = 32 * 1024
const maxBusySendBufferBytes = 512 * 1024
const maxBusySendBufferCeiling = 4 << 20
const maxCachedSendBufferSize = 2048

// sendCacheBound sets the busy bound from the bytes in flight as an ACK
// starts, before it retires any: the buffers an ACK retires are its own bytes
// leaving flight, so a bound read after them would shrink under the burst it
// is for. It is the flight, at least maxBusySendBufferBytes and at most
// maxBusySendBufferCeiling, with a buffer per 2 KiB of it. A fixed 512 KiB was
// about a third of a loopback Bulk window at a window gain of four
// (bbrHostCwndGain), and most of each ACK's buffers spilled. The cache is
// trimmed to the new bound here too, so buffers kept under an earlier, larger
// flight last only until the next ACK (docs/RECEIVE_FAST_PATH.md, stage 3).
func (c *Conn) sendCacheBound(flight uint64) {
	bytes := int(min(max(flight, maxBusySendBufferBytes), maxBusySendBufferCeiling))
	c.busySendBufferBytes = bytes
	c.trimSendBuffersTo(bytes/maxCachedSendBufferSize, bytes)
}

// unqueue takes n bytes off the queue and, if that empties it, trims the
// cache to the idle bound. putSendBuffer trims when it finds the queue empty,
// but the item that empties it may have no buffer to put (an empty FIN, a
// control frame, a frame retired by another one, as MAX_STREAMS retires a
// queued STREAMS_BLOCKED), which would leave a busy cache, up to
// maxBusySendBufferCeiling, on an idle connection.
func (c *Conn) unqueue(n int) {
	c.queuedBytes -= n
	if c.queuedBytes == 0 {
		c.trimSendBuffers()
	}
}

// busySendBuffers is the busy bound in buffers and bytes: the last ACK's
// (sendCacheBound), or the floor before the first.
func (c *Conn) busySendBuffers() (count, bytes int) {
	bytes = max(c.busySendBufferBytes, maxBusySendBufferBytes)
	return bytes / maxCachedSendBufferSize, bytes
}

// sharedSendBuffers holds retired stream payload buffers of exactly
// maxCachedSendBufferSize across connections, bounded by the garbage
// collector. A buffer is cleared before it enters, so one connection's bytes
// never sit in memory another connection may hold, and every user overwrites
// it from the start anyway (WriteBuffer appends to storage[:0]).
var sharedSendBuffers sendBufferPool = new(sync.Pool)

// sendBufferPool is the part of sync.Pool sharedSendBuffers uses, so a test
// can swap in a pool that never drops buffers.
type sendBufferPool interface {
	Get() any
	Put(any)
}

func (c *Conn) takeSendBuffer(size int) []byte {
	if size == 0 || size > maxCachedSendBufferSize {
		return nil
	}
	for i := len(c.sendBuffers) - 1; i >= 0; i-- {
		buffer := c.sendBuffers[i]
		if cap(buffer) < size {
			continue
		}
		last := len(c.sendBuffers) - 1
		c.sendBuffers[i] = c.sendBuffers[last]
		c.sendBuffers[last] = nil
		c.sendBuffers = c.sendBuffers[:last]
		c.cachedSendBufferBytes -= cap(buffer)
		return buffer[:0]
	}
	if shared, ok := sharedSendBuffers.Get().(*[maxCachedSendBufferSize]byte); ok {
		return shared[:0]
	}
	return make([]byte, 0, maxCachedSendBufferSize)
}

func (c *Conn) putSendBuffer(buffer []byte) {
	if cap(buffer) == 0 || cap(buffer) > maxCachedSendBufferSize {
		return
	}
	count, bytes := maxCachedSendBuffers, maxCachedSendBufferBytes
	if c.queuedBytes != 0 {
		count, bytes = c.busySendBuffers()
	}
	if len(c.sendBuffers) >= count || cap(buffer) > bytes-c.cachedSendBufferBytes {
		shareSendBuffer(buffer)
	} else {
		c.sendBuffers = append(c.sendBuffers, buffer[:0])
		c.cachedSendBufferBytes += cap(buffer)
	}
	if c.queuedBytes == 0 {
		c.trimSendBuffers()
	}
}

// trimSendBuffers shrinks the cache to the idle bound, newest buffers first.
func (c *Conn) trimSendBuffers() {
	c.trimSendBuffersTo(maxCachedSendBuffers, maxCachedSendBufferBytes)
}

// trimSendBuffersTo gives sharedSendBuffers the cached buffers past count
// buffers or bytes bytes.
func (c *Conn) trimSendBuffersTo(count, bytes int) {
	for len(c.sendBuffers) > count || c.cachedSendBufferBytes > bytes {
		last := len(c.sendBuffers) - 1
		buffer := c.sendBuffers[last]
		c.sendBuffers[last] = nil
		c.sendBuffers = c.sendBuffers[:last]
		c.cachedSendBufferBytes -= cap(buffer)
		shareSendBuffer(buffer)
	}
}

// shareSendBuffer clears a full-size buffer and gives it to
// sharedSendBuffers; it drops any other.
func shareSendBuffer(buffer []byte) {
	if cap(buffer) == maxCachedSendBufferSize {
		full := buffer[:maxCachedSendBufferSize]
		clear(full)
		sharedSendBuffers.Put((*[maxCachedSendBufferSize]byte)(full))
	}
}

// Called only after successful logical completion. Split groups retain their
// payload until ordinary garbage collection; a partial fragment ACK is never
// sufficient to recycle shared data. Stale packet/queue references are guarded
// by acked before they can inspect the frame again.
func (c *Conn) recycleStreamItem(item *sendItem) {
	if item.delivery != nil && item.delivery.ledger != nil {
		return
	}
	frame, ok := item.frame.(wire.StreamFrame)
	if !ok {
		return
	}
	c.putSendBuffer(frame.Data)
	item.frame = nil
}

// multipathFlight is the connection's bytes in flight across its paths.
func (c *Conn) multipathFlight() uint64 {
	if state, ok := c.multipath.only(); ok {
		if state.application == nil {
			return 0
		}
		return state.application.sent.BytesInFlight
	}
	var flight uint64
	for _, state := range c.multipath.paths {
		if state.application != nil {
			flight += state.application.sent.BytesInFlight
		}
	}
	return flight
}
