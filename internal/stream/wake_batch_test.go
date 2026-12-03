package stream

import (
	"io"
	"testing"
)

func closed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// Inside an open burst, Push records the stream and leaves its waiting reader
// asleep; Flush wakes it once, however many pushes the burst made. Data and a
// FIN-only frame both count.
func TestWakeBatchDefersPushToFlush(t *testing.T) {
	flow, _ := NewFlow(1000)
	r, _ := NewReceive(flow, 100, 100)
	var b WakeBatch
	r.SetWakeBatch(&b)
	buf := make([]byte, 100)
	_, _, wait, _ := r.ReadWait(buf, false)
	if wait == nil {
		t.Fatal("empty stream did not wait")
	}
	b.Begin()
	for i := range 3 {
		if err := r.Push(uint64(10*i), make([]byte, 10), false); err != nil {
			t.Fatal(err)
		}
	}
	if closed(wait) {
		t.Fatal("Push woke the reader inside a burst")
	}
	if len(b.held) != 1 {
		t.Fatal("stream recorded more than once", len(b.held))
	}
	b.Flush()
	if !closed(wait) {
		t.Fatal("Flush did not wake the reader")
	}
	if n, err, _, _ := r.ReadWait(buf, false); n != 30 || err != nil {
		t.Fatal("read", n, err)
	}
	_, _, wait, _ = r.ReadWait(buf, false)
	b.Begin()
	if err := r.Push(30, nil, true); err != nil {
		t.Fatal(err)
	}
	if closed(wait) {
		t.Fatal("FIN woke the reader inside a burst")
	}
	b.Flush()
	if !closed(wait) {
		t.Fatal("Flush did not wake the reader for FIN")
	}
	if _, err, _, _ := r.ReadWait(buf, false); err != io.EOF {
		t.Fatal("EOF", err)
	}
}

// Outside a burst, and without a batch, Push wakes at once; a reset always does.
func TestWakeBatchClosedWakesAtOnce(t *testing.T) {
	flow, _ := NewFlow(1000)
	r, _ := NewReceive(flow, 100, 100)
	var b WakeBatch
	r.SetWakeBatch(&b)
	buf := make([]byte, 100)
	_, _, wait, _ := r.ReadWait(buf, false)
	if err := r.Push(0, make([]byte, 10), false); err != nil {
		t.Fatal(err)
	}
	if !closed(wait) {
		t.Fatal("Push outside a burst did not wake")
	}
	r.ReadWait(buf, false)
	_, _, wait, _ = r.ReadWait(buf, false)
	b.Begin()
	if err := r.Reset(10, 7); err != nil {
		t.Fatal(err)
	}
	if !closed(wait) {
		t.Fatal("reset inside a burst did not wake at once")
	}
	b.Flush()

	plain, _ := NewReceive(flow, 100, 100)
	_, _, wait, _ = plain.ReadWait(buf, false)
	if err := plain.Push(0, make([]byte, 10), false); err != nil {
		t.Fatal(err)
	}
	if !closed(wait) {
		t.Fatal("Push without a batch did not wake")
	}
}
