package transport

import (
	"sync"

	"github.com/getlantern/photon/internal/wire"
)

// Bound retained idle payload capacity to 32 KiB per active connection. This cache is
// owned by the serialized engine. A bulk sender has far more than 32 KiB in
// flight, and an ACK retires many buffers at once, so buffers retired past the
// cache go to sharedSendBuffers, which writes that miss the cache draw from.
const maxCachedSendBuffers = 256
const maxCachedSendBufferBytes = 512 * 1024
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
	if len(c.sendBuffers) == maxCachedSendBuffers || cap(buffer) > maxCachedSendBufferBytes-c.cachedSendBufferBytes {
		if cap(buffer) == maxCachedSendBufferSize {
			full := buffer[:maxCachedSendBufferSize]
			clear(full)
			sharedSendBuffers.Put((*[maxCachedSendBufferSize]byte)(full))
		}
		return
	}
	c.sendBuffers = append(c.sendBuffers, buffer[:0])
	c.cachedSendBufferBytes += cap(buffer)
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
