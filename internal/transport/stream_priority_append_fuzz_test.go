package transport

import (
	"testing"

	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/wire"
)

// Appends between selections, as a sender writing while it sends: the head
// prioritizeStreams leaves must be the reference choice after every append
// and pop, whether the queue stays one stream's unsent data (the incremental
// check) or an append breaks that (another stream, a retransmission).
func FuzzStreamPriorityAppend(f *testing.F) {
	f.Add([]byte{1, 1, 1, 1, 0, 1, 1, 0, 1})
	f.Add([]byte{1, 1, 1, 9, 1, 0, 1, 33, 1, 0})
	f.Add([]byte{1, 1, 129, 1, 0, 0, 1, 65, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 256 {
			data = data[:256]
		}
		c := &Conn{}
		c.streams.objects = make(map[uint64]*streamState)
		for id := uint64(0); id < 16; id += 4 {
			c.streams.objects[id] = &streamState{send: &stream.Send{}, priority: streamPriority{uint8(id / 4 % 3), id%8 == 0}}
		}
		q := &numberSpace{}
		offset := uint64(0)
		for _, b := range data {
			if b == 0 {
				// Pop the head, as a sent packet does.
				if len(q.queue) > 0 {
					q.queue[0] = nil
					q.queue = q.queue[1:]
				}
			} else {
				id := uint64(b>>1&3) * 4
				if b&1 != 0 {
					id = 0 // mostly the bulk stream
				}
				item := &sendItem{queued: true, transmitted: b&32 != 0, frame: wire.StreamFrame{StreamID: id, Offset: offset, Data: []byte{b}}}
				offset++
				if b&128 != 0 {
					item.frame = wire.PingFrame{}
				}
				q.appendQueue(item)
			}
			if len(q.queue) == 0 {
				continue
			}
			expected := referencePriorityIndex(c, q)
			before := append([]*sendItem(nil), q.queue...)
			c.prioritizeStreams(q)
			if _, ok := before[0].frame.(wire.StreamFrame); ok && expected >= 0 && q.queue[0] != before[expected] {
				t.Fatalf("head %p, want the reference choice %d", q.queue[0], expected)
			}
		}
	})
}
