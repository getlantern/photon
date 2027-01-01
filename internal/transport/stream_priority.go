package transport

import "github.com/getlantern/photon/internal/wire"

type streamPriority struct {
	urgency     uint8
	incremental bool
}

type streamPriorityCursor struct {
	id    uint64
	valid bool
}

// SetStreamPriority changes queued and future STREAM scheduling without changing
// flow-control credit, delivery ownership, or already sealed packets.
func (c *Conn) SetStreamPriority(id uint64, urgency int8, incremental bool) {
	if s := c.streams.objects[id]; s != nil && s.send != nil {
		s.priority = streamPriority{uint8(max(int8(0), min(int8(7), urgency))), incremental}
	}
}

func (c *Conn) streamPriority(id uint64) streamPriority {
	if s := c.streams.objects[id]; s != nil {
		return s.priority
	}
	return streamPriority{3, true}
}

// maxQueuedFrames bounds the application frames waiting to be sent before
// new stream data waits too. Choosing each packet's stream scans the queue,
// so its length is the per-packet cost: about 5 ns a frame, so 1024 cost
// about 5 µs. A write of one byte is one frame, so without the bound tiny
// writes could queue tens of thousands. Priority orders only what is
// queued, so the bound is no tighter than the 1 MiB of stream data, in
// frames of about a packet each, that the send buffer has queued.
const maxQueuedFrames = 1024

// checkRetirements fails with CONNECTION_ID_LIMIT_ERROR if queueing adding
// more RETIRE_CONNECTION_IDs for path would leave too many unacknowledged:
// more than four times our active_connection_id_limit for those the peer asked
// for, in a frame of frameType, where RFC 9000 Section 5.1.2 has an endpoint
// allow at least twice. This end's own (frameType 0) stop at twice, so they
// can't leave a peer that replaces its IDs (localIDs.renew) to exceed the
// bound. A peer retiring every earlier ID with each new one, and not
// acknowledging, would otherwise queue one per frame it sends. peerIDs
// already answers each sequence number once. retiresOutstanding counts each
// RETIRE once, by the path it retires on, from when it is queued until it is
// acknowledged, whatever queue holds it and through loss and requeueing.
// One dropped unacknowledged leaves the count high, so only an exact count,
// taken when the count reaches the bound, can fail the connection.
func (c *Conn) checkRetirements(path uint64, adding int, frameType uint64) error {
	// The parameter may be as large as a varint: keep its multiples in an int.
	limit := 2 * int(min(max(c.config.Parameters.ActiveConnectionIDLimit, 2), 1<<28))
	if frameType != 0 {
		limit *= 2
	}
	if adding == 0 || c.retiresOutstanding[path]+adding <= limit {
		return nil
	}
	tooMany := &TransportError{Code: 9, FrameType: frameType, Reason: "too many connection IDs awaiting retirement"}
	// Nothing changed since the last exact count: it stands. Migration
	// cleanup waiting at the bound retries before every packet.
	if c.retiresRecounted[path] {
		return tooMany
	}
	outstanding := c.countRetirements(path)
	if c.retiresOutstanding == nil {
		c.retiresOutstanding = map[uint64]int{}
		c.retiresRecounted = map[uint64]bool{}
	}
	c.retiresOutstanding[path] = outstanding
	c.retiresRecounted[path] = true
	if outstanding+adding > limit {
		return tooMany
	}
	return nil
}

// countRetirements counts the unacknowledged RETIRE_CONNECTION_IDs for path
// in every application queue and sent-packet ledger.
func (c *Conn) countRetirements(path uint64) int {
	c.retireRecounts++
	n := 0
	c.visitRetirements(path, func(*sendItem) { n++ })
	return n
}

// visitRetirements calls retire with each unacknowledged RETIRE_CONNECTION_ID
// for path once.
func (c *Conn) visitRetirements(path uint64, retire func(*sendItem)) {
	visit := func(item *sendItem) {
		if p, ok := retirementPath(item.frame); ok && p == path && !item.acked {
			retire(item)
		}
	}
	spaces := []*numberSpace{&c.spaces[applicationSpace]}
	if c.multipath != nil {
		for _, state := range c.multipath.all() {
			if state.application != nil && state.application.space != &c.spaces[applicationSpace] {
				spaces = append(spaces, state.application.space)
			}
		}
	}
	seen := map[*sendItem]bool{}
	for _, s := range spaces {
		for _, item := range s.queue {
			if item != nil && !seen[item] {
				seen[item] = true
				visit(item)
			}
		}
		for _, item := range s.sent.items() {
			if item != nil && !seen[item] {
				seen[item] = true
				visit(item)
			}
		}
	}
}

// retirementPath reports the path a RETIRE_CONNECTION_ID frame retires on.
func retirementPath(f wire.Frame) (uint64, bool) {
	switch f := f.(type) {
	case wire.RetireConnectionIDFrame:
		return 0, true
	case wire.PathRetireConnectionIDFrame:
		return f.PathID, true
	}
	return 0, false
}

// countRetire counts item in retiresOutstanding if it is a RETIRE not yet
// counted; uncountRetire releases it once acknowledged.
func (c *Conn) countRetire(item *sendItem) {
	path, ok := retirementPath(item.frame)
	if !ok || item.retireCounted {
		return
	}
	if c.retiresOutstanding == nil {
		c.retiresOutstanding = map[uint64]int{}
		c.retiresRecounted = map[uint64]bool{}
	}
	item.retireCounted = true
	c.retiresOutstanding[path]++
	c.retiresRecounted[path] = false
}
func (c *Conn) uncountRetire(item *sendItem) {
	if path, ok := retirementPath(item.frame); ok && item.retireCounted {
		item.retireCounted = false
		c.retiresOutstanding[path]--
		c.retiresRecounted[path] = false
	}
}

// queuedFrames is how many application frames wait to be sent, on every
// path.
func (c *Conn) queuedFrames() int {
	if c.multipath == nil {
		return len(c.spaces[applicationSpace].queue)
	}
	if state, ok := c.multipath.only(); ok {
		if state.application == nil {
			return 0
		}
		return len(state.application.space.queue)
	}
	n := 0
	for _, state := range c.multipath.all() {
		if state.application != nil {
			n += len(state.application.space.queue)
		}
	}
	return n
}

// prioritizeStreams moves one selected item to the queue head. Non-STREAM slots
// retain their positions, preserving control and DATAGRAM service. Within STREAM work, retransmitted
// bytes precede fresh bytes, then urgency determines precedence. Incremental
// streams share turns with the lowest-ID non-incremental stream at that urgency.
// Selection does not advance a cursor: congestion, pacing, validation or budget
// failure must not consume a scheduling turn.
func (c *Conn) prioritizeStreams(s *numberSpace) {
	if len(s.queue) < 2 {
		return
	}
	if _, ok := s.queue[0].frame.(wire.StreamFrame); !ok {
		return
	}
	tail := s.queue[len(s.queue)-1]
	// A lost item is requeued under the same pointer, as a retransmission
	// that must go first: the remembered tail only stands while unsent.
	if s.uniformTail == tail && !tail.transmitted && !s.queue[0].acked {
		return
	}
	// A bulk sender appends to a uniform queue between nearly every packet;
	// rescanning all of it each time cost O(queue) per packet. If only that
	// stream's unsent data was appended, the queue is still uniform.
	if s.uniformTail != nil && !s.queue[0].acked && s.uniformAppended() {
		s.uniformTail = tail
		return
	}
	index, uniform := c.prioritizedStreamIndex(s)
	if index >= 0 {
		moveQueueHead(s, index)
	}
	s.uniformTail = nil
	if uniform {
		for _, item := range s.queue {
			if frame, ok := item.frame.(wire.StreamFrame); ok && !item.acked {
				s.uniformTail, s.uniformStream = tail, frame.StreamID
				break
			}
		}
	}
}

// uniformAppended reports whether what was queued after the remembered
// uniform tail leaves the queue uniform: unsent data of the same stream, or
// what the priority scan skips (acknowledged items, other frames). A lost
// item is requeued at the end as transmitted, and a tail that has left the
// queue can't anchor the check, so both send it back to a full scan.
func (s *numberSpace) uniformAppended() bool {
	for i := len(s.queue) - 1; i >= 0; i-- {
		item := s.queue[i]
		if item == s.uniformTail {
			return !item.transmitted
		}
		if item.acked {
			continue
		}
		frame, ok := item.frame.(wire.StreamFrame)
		if !ok {
			continue
		}
		if item.transmitted || frame.StreamID != s.uniformStream {
			return false
		}
	}
	return false
}

// prioritizedStreamIndex also reports whether the queue holds one stream's
// data with no retransmission among it, so no later pop can change the
// choice, only something appended.
func (c *Conn) prioritizedStreamIndex(s *numberSpace) (int, bool) {
	uniform, haveID := true, false
	var uniformID uint64
	bestClass := 16
	var cursor streamPriorityCursor
	first, after, nonIncremental := -1, -1, -1
	var firstID, afterID, nonIncrementalID uint64
	consider := func(index int, id uint64) {
		if first < 0 || id < firstID {
			first, firstID = index, id
		}
		if cursor.valid && id > cursor.id && (after < 0 || id < afterID) {
			after, afterID = index, id
		}
	}
	for i, item := range s.queue {
		if item.acked {
			continue
		}
		frame, ok := item.frame.(wire.StreamFrame)
		if !ok {
			continue
		}
		if item.transmitted || (haveID && frame.StreamID != uniformID) {
			uniform = false
		}
		uniformID, haveID = frame.StreamID, true
		priority := c.streamPriority(frame.StreamID)
		class := int(priority.urgency)
		if !item.transmitted {
			class += 8
		}
		if class > bestClass {
			continue
		}
		if class < bestClass {
			bestClass = class
			cursor = c.streams.priorityCursor[class]
			first, after, nonIncremental = -1, -1, -1
		}
		if priority.incremental {
			consider(i, frame.StreamID)
		} else if nonIncremental < 0 || frame.StreamID < nonIncrementalID {
			nonIncremental, nonIncrementalID = i, frame.StreamID
		}
	}
	if nonIncremental >= 0 {
		consider(nonIncremental, nonIncrementalID)
	}
	if after >= 0 {
		first = after
	}
	return first, uniform
}

func moveQueueHead(s *numberSpace, index int) {
	if index == 0 {
		return
	}
	item := s.queue[index]
	for i := 0; i <= index; i++ {
		if _, ok := s.queue[i].frame.(wire.StreamFrame); ok {
			item, s.queue[i] = s.queue[i], item
		}
	}
}

func (c *Conn) commitStreamPriority(item *sendItem) {
	if frame, ok := item.frame.(wire.StreamFrame); ok {
		class := int(c.streamPriority(frame.StreamID).urgency)
		if !item.transmitted {
			class += 8
		}
		c.streams.priorityCursor[class] = streamPriorityCursor{frame.StreamID, true}
	}
	item.transmitted = true
}
