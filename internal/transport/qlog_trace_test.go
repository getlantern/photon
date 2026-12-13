package transport

import (
	"bytes"
	"testing"

	"github.com/getlantern/photon/qlogwriter"
)

type closeCounter struct {
	bytes.Buffer
	closed int
}

func (c *closeCounter) Close() error { c.closed++; return nil }

// A trace no connection took a producer from still closes its output.
func TestCloseUnusedTrace(t *testing.T) {
	CloseUnusedTrace(nil)
	var out closeCounter
	trace := qlogwriter.NewFileSeq(&out)
	go trace.Run()
	CloseUnusedTrace(trace)
	if out.closed != 1 {
		t.Fatalf("output closed %d times", out.closed)
	}
	CloseUnusedTrace(trace) // a closed trace offers no producer
	if out.closed != 1 {
		t.Fatalf("output closed %d times after a second call", out.closed)
	}
}
