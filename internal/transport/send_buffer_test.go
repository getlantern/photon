package transport

import (
	"bytes"
	"errors"
	"testing"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

func TestSendBufferLateACKAndLoss(t *testing.T) {
	c := &Conn{}
	payload := bytes.Repeat([]byte{0x41}, 1140)
	item := &sendItem{frame: wire.StreamFrame{Data: payload}, queued: true}
	s := &numberSpace{sent: sentOf(map[uint64]*sendItem{0: item, 1: item}), queue: []*sendItem{item}}
	complete := func(item *sendItem) error { c.recycleStreamItem(item); return nil }
	refused := errors.New("completion refused")
	if err := acknowledgeFrame(s, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 0, Largest: 0}}}, func(*sendItem) error { return refused }); !errors.Is(err, refused) || len(c.sendBuffers) != 0 || item.acked {
		t.Fatal("failed completion released storage", err)
	}
	if err := acknowledgeFrame(s, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 1, Largest: 1}}}, complete); err != nil {
		t.Fatal(err)
	}
	if len(c.sendBuffers) != 1 || !item.acked || item.frame != nil {
		t.Fatal("completed payload still owned by old item")
	}
	reused := c.takeSendBuffer(1140)
	if cap(reused) != cap(payload) || &reused[:cap(reused)][0] != &payload[0] {
		t.Fatal("buffer not reused")
	}
	reused = append(reused, bytes.Repeat([]byte{0x42}, 1140)...)
	destination := &numberSpace{}
	queueLostItems(s, destination, []recovery.Packet{{Number: 0}, {Number: 1}})
	if len(destination.queue) != 0 {
		t.Fatal("retransmitted recycled bytes")
	}
	if err := acknowledgeFrame(s, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 0, Largest: 1}}}, complete); err != nil || len(c.sendBuffers) != 0 {
		t.Fatal("late ACK released active reused buffer", err)
	}
	pruneAcknowledged(s)
	if s.sent.len() != 0 {
		t.Fatal("stale packet mappings survived")
	}
}

func TestSplitSendBufferNotRecycled(t *testing.T) {
	c := &Conn{}
	frame := wire.StreamFrame{Data: make([]byte, 1400)}
	charge := len(frame.Data) + 32 + streamSplitReservation(len(frame.Data))
	if err := c.enqueue(applicationSpace, frame, charge); err != nil {
		t.Fatal(err)
	}
	s := &c.spaces[applicationSpace]
	root := s.queue[0]
	if err := c.splitQueuedStream(s, 0, 700); err != nil {
		t.Fatal(err)
	}
	for _, item := range s.queue {
		if err := acknowledgeSendItem(item, func(root *sendItem) error { c.recycleStreamItem(root); return nil }); err != nil {
			t.Fatal(err)
		}
		if len(c.sendBuffers) != 0 {
			t.Fatal("split payload recycled")
		}
	}
	if !root.acked {
		t.Fatal("split write not completed")
	}
}

func TestSendBufferCacheBoundAndRelease(t *testing.T) {
	c := &Conn{}
	for i := 0; i < maxCachedSendBuffers+10; i++ {
		c.putSendBuffer(bytes.Repeat([]byte{0x41}, maxCachedSendBufferSize))
	}
	c.putSendBuffer(make([]byte, maxCachedSendBufferSize+1))
	if len(c.sendBuffers) != maxCachedSendBufferBytes/maxCachedSendBufferSize || c.cachedSendBufferBytes != maxCachedSendBufferBytes {
		t.Fatal("cache bound")
	}
	if c.takeSendBuffer(0) != nil || c.takeSendBuffer(maxCachedSendBufferSize+1) != nil {
		t.Fatal("invalid size used cache")
	}
	// Removing a buffer returns its capacity to the cache budget. A smaller
	// replacement must not let a larger buffer overcommit that budget.
	c.takeSendBuffer(1)
	c.putSendBuffer(make([]byte, 512))
	before := c.cachedSendBufferBytes
	c.putSendBuffer(make([]byte, maxCachedSendBufferSize))
	if c.cachedSendBufferBytes != before {
		t.Fatal("capacity overcommit")
	}
	c = &Conn{}
	for i := 0; i < maxCachedSendBuffers+10; i++ {
		c.putSendBuffer(make([]byte, 64))
	}
	if len(c.sendBuffers) != maxCachedSendBuffers || c.cachedSendBufferBytes != maxCachedSendBuffers*64 {
		t.Fatal("entry bound")
	}
	// Cache selection preserves buffers too small for a larger write.
	c = &Conn{}
	small := make([]byte, 16)
	c.putSendBuffer(small)
	if got := c.takeSendBuffer(17); cap(got) < 17 || len(c.sendBuffers) != 1 || &c.sendBuffers[0][:1][0] != &small[:1][0] {
		t.Fatal("undersized buffer consumed")
	}
}

// Buffers retired past the per-connection cache go to the shared pool,
// cleared first, so a connection's plaintext doesn't sit in memory another
// connection may draw; a write that misses the cache still gets a full-size
// buffer.
func TestSendBufferOverflowIsClearedAndShared(t *testing.T) {
	c := &Conn{}
	for range maxCachedSendBufferBytes / maxCachedSendBufferSize {
		c.putSendBuffer(make([]byte, maxCachedSendBufferSize))
	}
	overflow := bytes.Repeat([]byte{0x41}, maxCachedSendBufferSize)
	c.putSendBuffer(overflow)
	if !bytes.Equal(overflow, make([]byte, maxCachedSendBufferSize)) {
		t.Fatal("overflow entered the shared pool uncleared")
	}
	empty := &Conn{}
	if got := empty.takeSendBuffer(1200); len(got) != 0 || cap(got) != maxCachedSendBufferSize {
		t.Fatalf("a cache miss gave len %d cap %d, want an empty %d-byte buffer", len(got), cap(got), maxCachedSendBufferSize)
	}
}

func TestSendBufferCleanup(t *testing.T) {
	for _, version := range []wire.Version{wire.Version1, wire.Version2} {
		client, _ := testPair(t, version, streamParameters())
		storage := bytes.Repeat([]byte{0x42}, 2048)
		client.putSendBuffer(storage)
		client.releaseTransportBuffers()
		if client.sendBuffers != nil || client.cachedSendBufferBytes != 0 || !bytes.Equal(storage, make([]byte, len(storage))) {
			t.Fatal("cleanup retained send plaintext")
		}
	}
}

// acknowledgeFrame acknowledges every packet in s's ledger that ack covers.
// Unlike recovery, which reports a packet newly acknowledged only once, it
// reports a covered entry again on every call, so these unit tests can retry
// a completion they refused; production fails the connection instead. Tests
// of the ledger contract itself use a real recovery.Sent.
func acknowledgeFrame(s *numberSpace, ack wire.AckFrame, complete func(*sendItem) error) error {
	var acked []recovery.Packet
	for pn := range s.sent.all() {
		if _, untracked := s.untracked[pn]; !untracked && ack.Acknowledges(pn) {
			acked = append(acked, recovery.Packet{Number: pn})
		}
	}
	return acknowledgeItems(s, ack, acked, complete)
}

// stackSendBufferPool never drops a buffer, unlike sync.Pool under GC or the
// race detector, so a test can follow one buffer through the shared pool.
type stackSendBufferPool struct{ buffers []any }

func (p *stackSendBufferPool) Get() any {
	if len(p.buffers) == 0 {
		return nil
	}
	b := p.buffers[len(p.buffers)-1]
	p.buffers = p.buffers[:len(p.buffers)-1]
	return b
}
func (p *stackSendBufferPool) Put(b any) { p.buffers = append(p.buffers, b) }

// A buffer one connection retires past its full cache is the one another
// connection's cache miss gets back: the same backing array, through the
// shared pool, not a fresh allocation.
func TestSendBufferReusedAcrossConnections(t *testing.T) {
	saved := sharedSendBuffers
	pool := &stackSendBufferPool{}
	sharedSendBuffers = pool
	defer func() { sharedSendBuffers = saved }()

	a := &Conn{}
	for range maxCachedSendBufferBytes / maxCachedSendBufferSize {
		a.putSendBuffer(make([]byte, maxCachedSendBufferSize))
	}
	retired := make([]byte, maxCachedSendBufferSize)
	a.putSendBuffer(retired)
	if len(pool.buffers) != 1 {
		t.Fatalf("overflow put %d buffers in the shared pool, want 1", len(pool.buffers))
	}
	b := &Conn{}
	got := b.takeSendBuffer(1200)
	if cap(got) != maxCachedSendBufferSize || &got[:1][0] != &retired[0] {
		t.Fatal("another connection's cache miss didn't get the retired buffer back")
	}
	if len(pool.buffers) != 0 {
		t.Fatal("the shared pool kept a buffer it handed out")
	}
}

// A connection with stream data queued or in flight caches retired buffers
// up to the busy bound, so an ACK's burst doesn't spill into the shared pool.
// The put that finds nothing queued any more trims the cache back to the
// idle bound, clearing what it gives the shared pool.
func TestSendBufferCacheGrowsWhileBusyAndTrimsWhenIdle(t *testing.T) {
	saved := sharedSendBuffers
	pool := &stackSendBufferPool{}
	sharedSendBuffers = pool
	defer func() { sharedSendBuffers = saved }()

	c := &Conn{queuedBytes: 1}
	maxBusySendBuffers := maxBusySendBufferBytes / maxCachedSendBufferSize
	for range maxBusySendBuffers + 10 {
		c.putSendBuffer(bytes.Repeat([]byte{0x41}, maxCachedSendBufferSize))
	}
	if len(c.sendBuffers) != maxBusySendBuffers || c.cachedSendBufferBytes != maxBusySendBuffers*maxCachedSendBufferSize {
		t.Fatal("busy cache holds", len(c.sendBuffers), "buffers,", c.cachedSendBufferBytes, "bytes")
	}
	if len(pool.buffers) != 10 {
		t.Fatal("past the busy bound", len(pool.buffers), "buffers went to the shared pool, want 10")
	}
	c.queuedBytes = 0
	c.putSendBuffer(make([]byte, maxCachedSendBufferSize))
	if len(c.sendBuffers) != maxCachedSendBufferBytes/maxCachedSendBufferSize || c.cachedSendBufferBytes != maxCachedSendBufferBytes {
		t.Fatal("idle cache holds", len(c.sendBuffers), "buffers,", c.cachedSendBufferBytes, "bytes")
	}
	if want := 10 + maxBusySendBuffers + 1 - maxCachedSendBufferBytes/maxCachedSendBufferSize; len(pool.buffers) != want {
		t.Fatal("the trim gave the shared pool", len(pool.buffers), "buffers, want", want)
	}
	for _, b := range pool.buffers {
		if !bytes.Equal(b.(*[maxCachedSendBufferSize]byte)[:], make([]byte, maxCachedSendBufferSize)) {
			t.Fatal("a trimmed buffer entered the shared pool uncleared")
		}
	}
}

// The busy bound follows the bytes in flight as an ACK starts: a 2 MiB
// flight caches that much, a far larger one stops at the ceiling, and a large
// queued backlog with little in flight keeps the floor.
func TestSendBufferBusyBoundFollowsFlight(t *testing.T) {
	saved := sharedSendBuffers
	defer func() { sharedSendBuffers = saved }()
	for _, tc := range []struct {
		queued int
		flight uint64
		want   int
	}{
		{4 << 20, 2 << 20, (2 << 20) / maxCachedSendBufferSize},
		{128 << 20, 64 << 20, maxBusySendBufferCeiling / maxCachedSendBufferSize},
		{64 << 20, 64 << 10, maxBusySendBufferBytes / maxCachedSendBufferSize},
	} {
		pool := &stackSendBufferPool{}
		sharedSendBuffers = pool
		c := &Conn{queuedBytes: tc.queued}
		c.sendCacheBound(tc.flight)
		for range tc.want + 10 {
			c.putSendBuffer(make([]byte, maxCachedSendBufferSize))
		}
		if len(c.sendBuffers) != tc.want || c.cachedSendBufferBytes != tc.want*maxCachedSendBufferSize {
			t.Fatal("flight", tc.flight, "queued", tc.queued, ": the cache holds", len(c.sendBuffers), "buffers, want", tc.want)
		}
		if len(pool.buffers) != 10 {
			t.Fatal("past the bound", len(pool.buffers), "buffers went to the shared pool, want 10")
		}
	}
}

// An ACK for a whole window keeps every buffer it retires, up to the bound
// read before it, and the next ACK trims the cache to its own bound, clearing
// what it gives the shared pool.
func TestSendBufferWholeWindowACKKeepsItsBuffers(t *testing.T) {
	saved := sharedSendBuffers
	pool := &stackSendBufferPool{}
	sharedSendBuffers = pool
	defer func() { sharedSendBuffers = saved }()
	c := &Conn{queuedBytes: 1}
	const window = 2 << 20
	c.sendCacheBound(window)
	for range window / maxCachedSendBufferSize {
		c.putSendBuffer(bytes.Repeat([]byte{0x41}, maxCachedSendBufferSize))
	}
	if len(c.sendBuffers) != window/maxCachedSendBufferSize || len(pool.buffers) != 0 {
		t.Fatal("the window's ACK kept", len(c.sendBuffers), "buffers and spilled", len(pool.buffers))
	}
	c.sendCacheBound(64 << 10)
	floor := maxBusySendBufferBytes / maxCachedSendBufferSize
	if len(c.sendBuffers) != floor || c.cachedSendBufferBytes != maxBusySendBufferBytes {
		t.Fatal("the next ACK left", len(c.sendBuffers), "buffers, want", floor)
	}
	if len(pool.buffers) != window/maxCachedSendBufferSize-floor {
		t.Fatal("the trim gave the shared pool", len(pool.buffers), "buffers")
	}
	for _, b := range pool.buffers {
		if !bytes.Equal(b.(*[maxCachedSendBufferSize]byte)[:], make([]byte, maxCachedSendBufferSize)) {
			t.Fatal("a trimmed buffer entered the shared pool uncleared")
		}
	}
}
