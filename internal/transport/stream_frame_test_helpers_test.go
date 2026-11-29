package transport

// writeStreamFrame commits a write as a frame of its own, never growing the
// stream's unsent tail frame, for tests that build a queue of several frames
// per stream (priority interleaving, partial resets across frames, the
// queue's frame bound).
func (c *Conn) writeStreamFrame(id uint64, data []byte, fin bool) (int, error) {
	return c.writeStream(id, data, fin, nil, false)
}
