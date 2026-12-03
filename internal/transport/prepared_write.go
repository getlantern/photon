package transport

import "github.com/getlantern/photon/internal/wire"

// PreparedChunk is one STREAM frame's worth of a large write, copied into a
// send buffer of its own and wrapped in the item that will queue it, off the
// connection's owner (docs/PREPARED_WRITES.md). The owner adopts it only if it
// is exactly the frame it would have built itself; otherwise it builds that
// frame from the caller's bytes as usual, and the chunk is released.
type PreparedChunk struct {
	item *sendItem
	// Offset and Len place the chunk in the stream.
	Offset uint64
	Len    int
}

// PrepareStreamChunks appends to dst the chunks of p, as the stream id's
// frames starting at offset, chunk bytes each but the last. It prepares
// nothing a send buffer can't hold.
func PrepareStreamChunks(dst []PreparedChunk, id, offset uint64, p []byte, chunk int) []PreparedChunk {
	if chunk <= 0 || chunk > maxCachedSendBufferSize {
		return dst
	}
	for len(p) > 0 {
		n := min(len(p), chunk)
		var buffer []byte
		if shared, ok := sharedSendBuffers.Get().(*[maxCachedSendBufferSize]byte); ok {
			buffer = shared[:0]
		} else {
			buffer = make([]byte, 0, maxCachedSendBufferSize)
		}
		frame := wire.StreamFrame{StreamID: id, Offset: offset, Data: append(buffer, p[:n]...)}
		dst = append(dst, PreparedChunk{item: &sendItem{frame: frame}, Offset: offset, Len: n})
		offset += uint64(n)
		p = p[n:]
	}
	return dst
}

// ReleasePreparedChunks returns the buffers of the chunks the owner didn't
// adopt, and clears chunks.
func ReleasePreparedChunks(chunks []PreparedChunk) {
	for i := range chunks {
		if item := chunks[i].item; item != nil {
			if f, ok := item.frame.(wire.StreamFrame); ok && cap(f.Data) == maxCachedSendBufferSize {
				full := f.Data[:maxCachedSendBufferSize]
				clear(full)
				sharedSendBuffers.Put((*[maxCachedSendBufferSize]byte)(full))
			}
		}
		chunks[i] = PreparedChunk{}
	}
}

// WriteStreamPrepared is WriteStream for data, the bytes chunk holds: it
// queues chunk's frame as is when that is the frame WriteStream would build
// for data now, and otherwise writes data as WriteStream does.
func (c *Conn) WriteStreamPrepared(id uint64, data []byte, chunk *PreparedChunk) (int, error) {
	c.prepared = chunk
	defer func() { c.prepared = nil }()
	return c.writeStream(id, data, false, nil, true)
}

// StreamWriteHint reports where stream id's next byte goes and the payload
// size of its last frame, for preparing the next write's chunks.
func (c *Conn) StreamWriteHint(id uint64) (offset uint64, chunk int) {
	if s := c.streams.objects[id]; s != nil && s.send != nil {
		return s.send.Offset(), c.lastPayloadLimit
	}
	return 0, 0
}
