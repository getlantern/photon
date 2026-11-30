package stream

import (
	"errors"
	"io"
	"math"
	"testing"
)

// ReadWait asks the owner for stream credit exactly when the stream's own
// consumption reaches its target, and not before.
func TestReadWaitStreamTarget(t *testing.T) {
	flow, _ := NewFlow(1000)
	r, _ := NewReceive(flow, 100, 100)
	r.SetNudge(50)
	if err := r.Push(0, make([]byte, 60), false); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 40)
	if n, err, _, notify := r.ReadWait(buf, false); n != 40 || err != nil || notify {
		t.Fatal("below the target", n, err, notify)
	}
	if n, err, _, notify := r.ReadWait(buf[:10], false); n != 10 || err != nil || !notify {
		t.Fatal("at the target", n, err, notify)
	}
	r.SetNudge(math.MaxUint64) // final size known: no stream target
	if _, _, _, notify := r.ReadWait(buf[:10], false); notify {
		t.Fatal("a disabled target nudged")
	}
}

// Reads on streams that each stay below their own target still reach the
// connection's, which they share.
func TestReadWaitConnectionTarget(t *testing.T) {
	flow, _ := NewFlow(1000)
	flow.SetNudge(50)
	a, _ := NewReceive(flow, 100, 100)
	b, _ := NewReceive(flow, 100, 100)
	for _, r := range []*Receive{a, b} {
		if err := r.Push(0, make([]byte, 30), false); err != nil {
			t.Fatal(err)
		}
	}
	buf := make([]byte, 30)
	if _, _, _, notify := a.ReadWait(buf, false); notify {
		t.Fatal("30 of 50 nudged")
	}
	if _, _, _, notify := b.ReadWait(buf, false); !notify {
		t.Fatal("the streams' combined reads reached the connection target without a nudge")
	}
}

// The first read to find the stream drained reports it once, even when it
// reads no bytes; a read that would block waits on a channel the next push
// closes; Peek never asks the owner for anything; Cancel ends every read.
func TestReadWaitDrainWaitPeekCancel(t *testing.T) {
	flow, _ := NewFlow(1000)
	r, _ := NewReceive(flow, 100, 100)
	buf := make([]byte, 8)
	_, err, wait, _ := r.ReadWait(buf, false)
	if !errors.Is(err, ErrWouldBlock) || wait == nil {
		t.Fatal("an empty stream", err)
	}
	if err := r.Push(0, nil, true); err != nil { // an empty FIN stream
		t.Fatal(err)
	}
	select {
	case <-wait:
	default:
		t.Fatal("a push didn't wake the waiting reader")
	}
	if n, _, _, notify := r.ReadWait(buf, true); n != 0 || notify {
		t.Fatal("peek nudged", notify)
	}
	if n, err, _, notify := r.ReadWait(buf, false); n != 0 || err != io.EOF || !notify {
		t.Fatal("a zero-byte EOF", n, err, notify)
	}
	if _, err, _, notify := r.ReadWait(buf, false); err != io.EOF || notify {
		t.Fatal("the drain was reported twice", err, notify)
	}
	canceled := errors.New("canceled")
	r.Cancel(canceled)
	if _, err, _, _ := r.ReadWait(buf, false); err != canceled {
		t.Fatal("a read after Cancel", err)
	}
}
