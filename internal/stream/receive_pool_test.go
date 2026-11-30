package stream

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

// A ring reused from the pool shows a new stream nothing of the stream that
// held it, whether that stream read its data or dropped it unread (Discard):
// with a gap at its start, a read finds nothing, and once the gap is filled
// it reads exactly the new stream's bytes.
func TestReusedRingHidesEarlierData(t *testing.T) {
	for _, release := range []string{"read", "discard"} {
		t.Run(release, func(t *testing.T) { testReusedRingHidesEarlierData(t, release) })
	}
}

func testReusedRingHidesEarlierData(t *testing.T, release string) {
	first, err := NewReceive(&Flow{limit: 1 << 20}, 65536, 65536)
	if err != nil {
		t.Fatal(err)
	}
	old := bytes.Repeat([]byte{'x'}, 1000)
	if err := first.Push(0, old, true); err != nil {
		t.Fatal(err)
	}
	if release == "read" {
		if got, err := io.ReadAll(readerOf(first)); err != nil || !bytes.Equal(got, old) {
			t.Fatal(len(got), err)
		}
	} else {
		first.Discard()
	}
	second, err := NewReceive(&Flow{limit: 1 << 20}, 65536, 65536)
	if err != nil {
		t.Fatal(err)
	}
	fresh := bytes.Repeat([]byte{'y'}, 1000)
	if err := second.Push(10, fresh[10:], true); err != nil {
		t.Fatal(err)
	}
	if n, err := second.Read(make([]byte, 100)); n != 0 || !errors.Is(err, ErrWouldBlock) {
		t.Fatal("read across a gap", n, err)
	}
	if err := second.Push(0, fresh[:10], false); err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(readerOf(second)); err != nil || !bytes.Equal(got, fresh) {
		t.Fatal("read", len(got), err)
	}
}

// A stream that carries a message and is read to its end returns its ring,
// so the next stream's ring costs no allocation.
func TestDrainedRingIsReused(t *testing.T) {
	flow := &Flow{limit: 1 << 30}
	message := bytes.Repeat([]byte{'m'}, 1040)
	buf := make([]byte, 2048)
	streams := make([]*Receive, 0, 202)
	for range cap(streams) {
		r, err := NewReceive(flow, 65536, 65536)
		if err != nil {
			t.Fatal(err)
		}
		streams = append(streams, r)
	}
	i := 0
	carry := func() {
		r := streams[i]
		i++
		if err := r.Push(0, message, true); err != nil {
			t.Fatal(err)
		}
		if n, err := r.Read(buf); n != len(message) || err != io.EOF {
			t.Fatal(n, err)
		}
	}
	carry()
	// Under -race sync.Pool drops Puts at random, so reuse shows as a
	// fraction of the 2 allocations a ring costs without it.
	limit := 0.0
	if raceEnabled {
		limit = 1
	}
	if allocations := testing.AllocsPerRun(200, carry); allocations > limit {
		t.Fatal("a drained stream's ring wasn't reused:", allocations)
	}
}

type receiveReader struct{ r *Receive }

func (x receiveReader) Read(p []byte) (int, error) {
	n, err := x.r.Read(p)
	if errors.Is(err, ErrWouldBlock) && n == 0 {
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}
func readerOf(r *Receive) io.Reader { return receiveReader{r} }
