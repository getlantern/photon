package transport

import "sync/atomic"

// A large write copies its bytes into frame-sized chunks on the writer's
// goroutine, and the owner commits each chunk as a frame's own storage,
// without copying it again. The owner publishes the chunk size it would
// commit (WriteChunkHint), and acknowledged frames' buffers come back to the
// connection's writers through a channel (ChunkPool): a buffer goes only
// from this connection to this connection, so it needs no clearing.

const chunkPoolSize = 4096

// chunkState is a connection's share of chunked writes.
type chunkState struct {
	hint atomic.Int32
	pool atomic.Pointer[chan []byte]
}

// WriteChunkHint is the payload a frame of a write carried at the owner's
// last chunked commit, or 0 before any.
func (c *Conn) WriteChunkHint() int { return int(c.chunks.hint.Load()) }

// ChunkPool is the connection's channel of recycled chunk buffers, made on
// first use. Safe from any goroutine.
func (c *Conn) ChunkPool() chan []byte {
	if p := c.chunks.pool.Load(); p != nil {
		return *p
	}
	ch := make(chan []byte, chunkPoolSize)
	if c.chunks.pool.CompareAndSwap(nil, &ch) {
		return ch
	}
	return *c.chunks.pool.Load()
}

// NewChunk is an empty buffer for a chunk: a recycled one, or a new one of
// the send buffers' size.
func NewChunk(pool chan []byte) []byte {
	select {
	case b := <-pool:
		return b[:0]
	default:
		return make([]byte, 0, maxCachedSendBufferSize)
	}
}

// WriteStreamChunks commits chunks to stream id in order, each as one
// frame's storage, without copying. It returns the bytes committed and how
// many chunks frames now own: a chunk committed in part is owned too, and
// its remainder must be written again from the caller's own bytes. It stops
// at the first chunk not committed whole.
func (c *Conn) WriteStreamChunks(id uint64, chunks [][]byte, limiter func(int) int) (n, used int, err error) {
	for i, chunk := range chunks {
		wrote, err := c.writeStreamWith(id, chunk, false, limiter, false, true)
		n += wrote
		if wrote > 0 {
			used = i + 1
		}
		if err != nil || wrote < len(chunk) {
			return n, used, err
		}
	}
	return n, used, nil
}
