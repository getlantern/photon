package transport

import (
	"errors"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/wire"
)

// While a gap holds up a waiting reader, a window doubles, and grants the
// credit, once what the gap holds fills a quarter of it: a stream's for its
// own gap, the connection's for all its streams'.
func TestReceiveWindowGrowsWhileGapIsOpen(t *testing.T) {
	const window, chunk = 8192, 512
	for _, tc := range []struct {
		name                 string
		initConn             uint64
		behind               []int // each stream's chunks behind its missing first one
		busy, fin            bool  // no reader waits; the last chunk ends the stream
		maxStream, maxConn   uint64
		wantStream, wantConn uint64
	}{
		{"a quarter of both", window, []int{4}, false, false, 8 * window, 8 * window, 2 * window, 2 * window},
		{"less than a quarter", window, []int{3}, false, false, 8 * window, 8 * window, window, window},
		{"no more than once", window, []int{12}, false, false, 8 * window, 8 * window, 2 * window, 2 * window},
		{"the stream's only", 2 * window, []int{4}, false, false, 8 * window, 8 * window, 2 * window, 2 * window},
		{"the connection's, across streams", window, []int{2, 2}, false, false, 8 * window, 8 * window, window, 2 * window},
		{"busy application", window, []int{8}, true, false, 8 * window, 8 * window, window, window},
		{"finished stream", window, []int{4}, false, true, 8 * window, 8 * window, window, 2 * window},
		{"capped", window, []int{4}, false, false, window + 100, window + 200, window + 100, window + 200},
		{"at their caps", window, []int{4}, false, false, window, window, window, window},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := gapServer(t, tc.initConn, window, tc.maxStream, tc.maxConn)
			for i, behind := range tc.behind {
				id := uint64(4 * i) // client-opened, bidirectional
				if !tc.busy {
					blockRead(t, server, id)
				}
				for n := range behind {
					pushChunk(t, server, id, 1+n, chunk, tc.fin && n == behind-1)
				}
			}
			s := server.streams.objects[0]
			if s.window != tc.wantStream || server.streams.window != tc.wantConn {
				t.Errorf("windows %d and %d, want %d and %d", s.window, server.streams.window, tc.wantStream, tc.wantConn)
			}
			// Nothing was read, so the credit is the whole window, even after
			// a last step to the maximum that is less than a doubling.
			if s.receive.Limit() != tc.wantStream {
				t.Errorf("stream credit to %d, want %d", s.receive.Limit(), tc.wantStream)
			}
			if server.streams.receive.Limit() != tc.wantConn {
				t.Errorf("connection credit to %d, want %d", server.streams.receive.Limit(), tc.wantConn)
			}
		})
	}
}

// A policy that refuses connection growth during a gap isn't asked again for
// each packet the gap holds up, only once the application has read a quarter
// of the window it refused. The stream's own window grows regardless.
func TestReceiveWindowGapGrowthDenied(t *testing.T) {
	const window, chunk = 8192, 512
	server := gapServer(t, window, window, 8*window, 8*window)
	asked := 0
	server.SetConnectionWindowPolicy(func(more uint64) bool {
		if asked++; more != window {
			t.Fatal("offered", more)
		}
		return false
	})
	blockRead(t, server, 0)
	for n := range 7 {
		pushChunk(t, server, 0, 1+n, chunk, false)
	}
	if asked != 1 || server.streams.window != window {
		t.Fatalf("asked %d times, connection window %d", asked, server.streams.window)
	}
	if got := server.streams.objects[0].window; got != 2*window {
		t.Fatal("stream window", got)
	}
	pushChunk(t, server, 0, 0, chunk, false)
	readWait(t, server, 0, 8*chunk) // a quarter of twice the window
	blockRead(t, server, 0)
	for n := range 4 {
		pushChunk(t, server, 0, 9+n, chunk, false)
	}
	if asked != 2 {
		t.Fatalf("asked %d times after a read, want 2", asked)
	}
}

// Once the application has read a quarter of the new windows, a gap can double
// them again, though the owner hasn't been told of the reads yet.
func TestReceiveWindowGapGrowthResumesAfterReads(t *testing.T) {
	const window, chunk = 8192, 512
	for _, tc := range []struct {
		name string
		read int // chunks
		want uint64
	}{{"a quarter", 8, 4 * window}, {"less", 7, 2 * window}} {
		t.Run(tc.name, func(t *testing.T) {
			server := gapServer(t, window, window, 16*window, 16*window)
			s, err := server.getStream(0)
			if err != nil {
				t.Fatal(err)
			}
			blockRead(t, server, 0)
			for n := range 4 {
				pushChunk(t, server, 0, 1+n, chunk, false)
			}
			if s.window != 2*window || server.streams.window != 2*window {
				t.Fatal("windows", s.window, server.streams.window)
			}
			pushChunk(t, server, 0, 0, chunk, false)
			for n := 5; n < tc.read; n++ {
				pushChunk(t, server, 0, n, chunk, false)
			}
			readWait(t, server, 0, tc.read*chunk)
			if s.readSeen != 0 {
				t.Fatal("the owner already counted the read")
			}
			blockRead(t, server, 0)
			for n := range 8 {
				pushChunk(t, server, 0, tc.read+1+n, chunk, false)
			}
			if s.window != tc.want || server.streams.window != tc.want {
				t.Errorf("windows %d and %d, want %d", s.window, server.streams.window, tc.want)
			}
		})
	}
}

// Neither a tiny stream the application reads to its end nor a reset that
// claims a large final size lets gaps that never close double the connection's
// window again.
func TestReceiveWindowGapGrowthNeedsRealReads(t *testing.T) {
	const window, chunk = 8192, 512
	server := gapServer(t, window, window, 16*window, 16*window)
	id := uint64(0)
	next := func() uint64 { id += 4; return id - 4 }
	hold := func(chunks int) {
		held := next()
		blockRead(t, server, held)
		for n := range chunks {
			pushChunk(t, server, held, 1+n, chunk, false)
		}
	}
	hold(4)
	if server.streams.window != 2*window {
		t.Fatal("connection window", server.streams.window)
	}
	tiny := next()
	pushChunk(t, server, tiny, 0, 1, true)
	if n, err := server.ReadStreamAt(tiny, make([]byte, 1), time.Unix(100, 0)); n != 1 {
		t.Fatal(n, err)
	}
	reset := next()
	if err := server.handleStreamFrame(wire.ResetStreamFrame{StreamID: reset, FinalSize: window / 2}); err != nil {
		t.Fatal(err)
	}
	if got := server.streams.receive.Consumed(); got < window/2 {
		t.Fatal("the reset consumed only", got)
	}
	hold(6)
	if got := server.streams.window; got != 2*window {
		t.Errorf("connection window %d, want %d", got, 2*window)
	}
}

// The connection's window grows again by what the application read from all its
// streams, though none has read enough yet for the owner to be told.
func TestReceiveWindowGapGrowthCountsAllStreams(t *testing.T) {
	const window, chunk = 8192, 512
	server := gapServer(t, window, 4*window, 16*window, 16*window)
	blockRead(t, server, 0)
	for n := range 4 {
		pushChunk(t, server, 0, 1+n, chunk, false)
	}
	if server.streams.window != 2*window {
		t.Fatal("connection window", server.streams.window)
	}
	for id := uint64(4); id <= 12; id += 4 {
		for n := range 3 {
			pushChunk(t, server, id, n, chunk, false)
		}
		readWait(t, server, id, 3*chunk)
	}
	for n := range 4 {
		pushChunk(t, server, 0, 5+n, chunk, false)
	}
	if got := server.streams.window; got != 4*window {
		t.Errorf("connection window %d, want %d", got, 4*window)
	}
}

// Closing a tiny gap in one stream, for the few bytes the application then
// reads, doesn't let what an open gap holds up in another double the
// connection's window again. Real reads then do.
func TestReceiveWindowTinyGapDoesNotGrowConnection(t *testing.T) {
	const window, chunk = 8192, 512
	server := gapServer(t, window, 4*window, 16*window, 16*window)
	blockRead(t, server, 0)
	for n := range 16 {
		pushChunk(t, server, 0, 1+n, chunk, false)
	}
	if server.streams.window != 2*window {
		t.Fatal("connection window", server.streams.window)
	}
	blockRead(t, server, 4)
	pushChunk(t, server, 4, 1, 1, false)
	pushChunk(t, server, 4, 0, 1, false)
	at := time.Unix(100, 0)
	if n, err := server.ReadStreamAt(4, make([]byte, 2), at); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	if got := server.streams.window; got != 2*window {
		t.Errorf("connection window %d after reading two bytes, want %d", got, 2*window)
	}
	pushChunk(t, server, 0, 0, chunk, false)
	if n, err := server.ReadStreamAt(0, make([]byte, 17*chunk), at); err != nil || n != 17*chunk {
		t.Fatal(n, err)
	}
	if got := server.streams.window; got != 4*window {
		t.Errorf("connection window %d after reading what the gap held up, want %d", got, 4*window)
	}
}

// Closing only the start of a gap, for the byte the application then reads,
// doesn't double the stream's window again. Reading what the gap held up does.
func TestReceiveWindowPartlyClosedGapDoesNotGrowStream(t *testing.T) {
	const window, chunk = 8192, 512
	server := gapServer(t, 16*window, window, 16*window, 32*window)
	blockRead(t, server, 0)
	for n := range 20 {
		pushChunk(t, server, 0, 1+n, chunk, false)
	}
	s := server.streams.objects[0]
	if s.window != 2*window {
		t.Fatal("stream window", s.window)
	}
	at := time.Unix(100, 0)
	pushChunk(t, server, 0, 0, 1, false)
	if n, err := server.ReadStreamAt(0, make([]byte, 1), at); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if s.window != 2*window {
		t.Errorf("stream window %d after reading a byte, want %d", s.window, 2*window)
	}
	blockRead(t, server, 0)
	pushChunk(t, server, 0, 0, chunk, false)
	if n, err := server.ReadStreamAt(0, make([]byte, 21*chunk), at); err != nil || n != 21*chunk-1 {
		t.Fatal(n, err)
	}
	if s.window != 4*window {
		t.Errorf("stream window %d after reading what the gap held up, want %d", s.window, 4*window)
	}
}

// Nor does what a gap still holds up, once a stream's window has grown at a
// gap's close with next to nothing read.
func TestReceiveWindowStreamGrowthAtGapCloseNeedsReads(t *testing.T) {
	const window, chunk = 8192, 512
	server := gapServer(t, 16*window, window, 16*window, 32*window)
	s, err := server.getStream(0)
	if err != nil {
		t.Fatal(err)
	}
	for n := range 12 {
		pushChunk(t, server, 0, 1+n, chunk, false)
	}
	blockRead(t, server, 0) // too late for the window to grow as data arrives
	pushChunk(t, server, 0, 0, 1, false)
	if n, err := server.ReadStreamAt(0, make([]byte, 1), time.Unix(100, 0)); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if s.window != 2*window {
		t.Fatal("stream window", s.window)
	}
	blockRead(t, server, 0)
	for n := range 8 {
		pushChunk(t, server, 0, 13+n, chunk, false)
	}
	if s.window != 2*window {
		t.Errorf("stream window %d with a byte read, want %d", s.window, 2*window)
	}
}

// Growth when a gap closes counts too: with nothing more read, what gaps hold
// up can't double the connection's window a second time.
func TestReceiveWindowGrowthAtGapCloseNeedsReads(t *testing.T) {
	const window, chunk = 8192, 512
	server := gapServer(t, window, 4*window, 16*window, 16*window)
	if _, err := server.getStream(0); err != nil {
		t.Fatal(err)
	}
	for n := range 12 {
		pushChunk(t, server, 0, 1+n, chunk, false)
	}
	blockRead(t, server, 0) // too late for the window to grow as data arrives
	pushChunk(t, server, 4, 1, 1, false)
	blockRead(t, server, 4)
	pushChunk(t, server, 4, 0, 1, false)
	if n, err := server.ReadStreamAt(4, make([]byte, 2), time.Unix(100, 0)); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	if server.streams.window != 2*window {
		t.Fatal("connection window", server.streams.window)
	}
	for n := range 8 {
		pushChunk(t, server, 0, 13+n, chunk, false)
	}
	if got := server.streams.window; got != 2*window {
		t.Errorf("connection window %d with two bytes read, want %d", got, 2*window)
	}
}

func readWait(t *testing.T, c *Conn, id uint64, want int) {
	t.Helper()
	if n, err, _, _ := c.StreamReceive(id).ReadWait(make([]byte, want), false); err != nil || n != want {
		t.Fatal(n, err)
	}
}

func gapServer(t *testing.T, initConn, initStream, maxStream, maxConn uint64) *Conn {
	t.Helper()
	p := streamParameters()
	p.InitialMaxData, p.InitialMaxStreamDataBidiRemote = initConn, initStream
	client, server := testPair(t, wire.Version1, p)
	server.config.MaxStreamReceiveWindow, server.config.MaxConnectionReceiveWindow = maxStream, maxConn
	drivePair(t, client, server, false, false)
	return server
}

func blockRead(t *testing.T, c *Conn, id uint64) {
	t.Helper()
	if _, err := c.getStream(id); err != nil {
		t.Fatal(err)
	}
	if _, err, _, _ := c.StreamReceive(id).ReadWait(make([]byte, 1), false); !errors.Is(err, stream.ErrWouldBlock) {
		t.Fatal(err)
	}
}

func pushChunk(t *testing.T, c *Conn, id uint64, i, size int, fin bool) {
	t.Helper()
	if err := c.handleStreamFrame(wire.StreamFrame{StreamID: id, Offset: uint64(i * size), Data: make([]byte, size), Fin: fin}); err != nil {
		t.Fatal(err)
	}
}
