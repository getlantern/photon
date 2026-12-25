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
// each packet the gap holds up, only once the application has read more. The
// stream's own window grows regardless.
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
	if err := server.growReceiveWindows(server.streams.objects[0], 1, time.Unix(100, 0)); err != nil {
		t.Fatal(err)
	}
	before := asked
	pushChunk(t, server, 0, 8, chunk, false)
	if asked != before+1 {
		t.Fatalf("asked %d more times after a read, want once", asked-before)
	}
}

// Once the application has read again, a gap can double the windows again.
func TestReceiveWindowGapGrowthResumesAfterRead(t *testing.T) {
	const window, chunk = 8192, 512
	server := gapServer(t, window, window, 16*window, 16*window)
	blockRead(t, server, 0)
	for n := range 4 {
		pushChunk(t, server, 0, 1+n, chunk, false)
	}
	pushChunk(t, server, 0, 0, chunk, false)
	at := time.Unix(100, 0)
	if n, err := server.ReadStreamAt(0, make([]byte, 5*chunk), at); err != nil || n != 5*chunk {
		t.Fatal(n, err)
	}
	stream, conn := server.streams.objects[0].window, server.streams.window
	blockRead(t, server, 0)
	for n := range stream / 4 / chunk {
		pushChunk(t, server, 0, 6+int(n), chunk, false)
	}
	if got := server.streams.objects[0].window; got != 2*stream {
		t.Errorf("stream window %d after a second gap, want %d", got, 2*stream)
	}
	if got := server.streams.window; got != 2*conn {
		t.Errorf("connection window %d after a second gap, want %d", got, 2*conn)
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
