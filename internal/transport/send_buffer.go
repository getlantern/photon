package transport

import (
	"sync"

	"github.com/getlantern/photon/internal/wire"
)

// The cache of retired payload buffers is owned by the serialized engine. An
// idle connection keeps at most 32 KiB of them. One with stream data still
// queued or in flight keeps up to 512 KiB: a bulk sender's ACKs retire buffers
// in bursts while its writes take them in others, and a cache that absorbs the
// difference spares every buffer a clear and a trip through sharedSendBuffers,
// about 5% of a bulk sender's CPU. The cache shrinks back to the idle bound
// when the last queued byte is acknowledged. Buffers retired past the cache go
// to sharedSendBuffers, which writes that miss the cache draw from.
const maxCachedSendBuffers = 32
const maxCachedSendBufferBytes = 32 * 1024
const maxBusySendBuffers = 256
const maxBusySendBufferBytes = 512 * 1024
const maxCachedSendBufferSize = 2048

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
		count, bytes = maxBusySendBuffers, maxBusySendBufferBytes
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

// unqueue takes n bytes off the queue and, if that empties it, trims the
// cache to the idle bound. putSendBuffer trims when it finds the queue empty,
// but the item that empties it may have no buffer to put (an empty FIN, a
// control frame, a frame retired by another one, as MAX_STREAMS retires a
// queued STREAMS_BLOCKED), which would leave the busy cache on an idle
// connection.
func (c *Conn) unqueue(n int) {
	c.queuedBytes -= n
	if c.queuedBytes == 0 {
		c.trimSendBuffers()
	}
}

// trimSendBuffers shrinks the cache to the idle bound, newest buffers first.
func (c *Conn) trimSendBuffers() {
	for len(c.sendBuffers) > maxCachedSendBuffers || c.cachedSendBufferBytes > maxCachedSendBufferBytes {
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
