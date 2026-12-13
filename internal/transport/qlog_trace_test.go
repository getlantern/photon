package transport

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getlantern/photon/qlogwriter"
)

type closeCounter struct {
	bytes.Buffer
	closed atomic.Int32
}

func (c *closeCounter) Close() error { c.closed.Add(1); return nil }

func waitClosed(t *testing.T, c *closeCounter, want int32) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for c.closed.Load() != want {
		if time.Now().After(deadline) {
			t.Fatalf("output closed %d times, want %d", c.closed.Load(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

// A trace no connection took a producer from still closes its output.
func TestCloseUnusedTrace(t *testing.T) {
	CloseUnusedTrace(nil)
	var out closeCounter
	trace := qlogwriter.NewFileSeq(&out)
	go trace.Run()
	CloseUnusedTrace(trace)
	waitClosed(t, &out, 1)
	CloseUnusedTrace(trace) // a closed trace offers no producer
	time.Sleep(10 * time.Millisecond)
	waitClosed(t, &out, 1)
}

type stuckTrace struct{ release chan struct{} }

func (s stuckTrace) AddProducer() qlogwriter.Recorder { return s }
func (stuckTrace) RecordEvent(qlogwriter.Event)       {}
func (s stuckTrace) Close() error                     { <-s.release; return nil }

// CloseUnusedTrace may run on the endpoint owner, so it doesn't wait for a
// trace's Close, which can wait for its output to flush.
func TestCloseUnusedTraceDoesNotWait(t *testing.T) {
	trace := stuckTrace{release: make(chan struct{})}
	defer close(trace.release)
	done := make(chan struct{})
	go func() { CloseUnusedTrace(trace); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("CloseUnusedTrace waited for the trace's Close")
	}
}
