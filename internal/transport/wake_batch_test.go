package transport

import (
	"testing"

	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/wire"
)

// A runtime that adopts a connection with streams already open attaches
// them to its wake batch too: inside a burst their Push defers the
// reader's wake to the burst's end, as a new stream's does.
func TestInstallWakeBatchCoversOpenStreams(t *testing.T) {
	c, _, _ := batchTestPair(t, wire.Version1)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	s := c.streams.objects[id]
	if s == nil || s.receive == nil {
		t.Fatal("no receive state for an open bidirectional stream")
	}
	var b stream.WakeBatch
	c.installWakeBatch(&b)
	if c.config.wakes != &b {
		t.Fatal("the connection's later streams wouldn't get the batch")
	}
	_, _, wait, _ := s.receive.ReadWait(make([]byte, 16), false)
	if wait == nil {
		t.Fatal("empty stream did not wait")
	}
	b.Begin()
	if err := s.receive.Push(0, []byte("data"), false); err != nil {
		t.Fatal(err)
	}
	select {
	case <-wait:
		t.Fatal("an already-open stream woke its reader inside the burst")
	default:
	}
	b.Flush()
	select {
	case <-wait:
	default:
		t.Fatal("Flush did not wake the already-open stream's reader")
	}
}
