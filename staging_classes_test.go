package quic

import (
	"bytes"
	"testing"
)

// A small write stages into the smallest block; more bytes move the stream to
// a larger class with what it staged intact; an emptied buffer is returned.
func TestStagingSizeClasses(t *testing.T) {
	s := &SendStream{streamHandle: &streamHandle{}}
	first := bytes.Repeat([]byte{'a'}, 1000)
	s.reserveStagingLocked(len(first))
	s.st.buf = append(s.st.buf, first...)
	if got := len(s.st.block.b); got != minStaging {
		t.Fatal("first block", got)
	}
	more := bytes.Repeat([]byte{'b'}, 5000)
	s.reserveStagingLocked(len(more))
	s.st.buf = append(s.st.buf, more...)
	if got := len(s.st.block.b); got != 2*minStaging {
		t.Fatal("grown block", got)
	}
	if !bytes.Equal(s.st.buf, append(append([]byte{}, first...), more...)) {
		t.Fatal("staged bytes lost in the move")
	}
	if &s.st.buf[0] != &s.st.block.b[0] {
		t.Fatal("buffer doesn't use its block")
	}
	full := bytes.Repeat([]byte{'c'}, streamStagingCap-len(s.st.buf))
	s.reserveStagingLocked(len(full))
	if got := len(s.st.block.b); got != streamStagingCap {
		t.Fatal("block at the cap", got)
	}
	s.st.buf = s.st.buf[:0]
	s.releaseStagingLocked()
	if s.st.block != nil || s.st.buf != nil {
		t.Fatal("an emptied buffer was kept")
	}
	for size, class := range map[int]int{1: 0, minStaging: 0, minStaging + 1: 1, streamStagingCap: 4} {
		if got := stagingClass(size); got != class {
			t.Fatal("class of", size, got)
		}
	}
}

// A block a drain is reading outside the lock isn't returned to the pool when
// a writer grows the buffer meanwhile: other streams taking blocks then can't
// overwrite the drain's snapshot. The drain's end returns it.
func TestGrowthDuringDrainRetiresTheBlock(t *testing.T) {
	s := &SendStream{streamHandle: &streamHandle{}}
	staged := bytes.Repeat([]byte{'a'}, 1000)
	s.reserveStagingLocked(len(staged))
	s.st.buf = append(s.st.buf, staged...)
	// The drain's snapshot, read outside the lock.
	s.st.draining = true
	snapshot := s.st.buf
	old := s.st.block
	more := bytes.Repeat([]byte{'b'}, 5000)
	s.reserveStagingLocked(len(more))
	s.st.buf = append(s.st.buf, more...)
	if s.st.retired != old {
		t.Fatal("the snapshot's block wasn't retired")
	}
	// Other streams take the pool's small blocks and fill them.
	for range 8 {
		b := getStaging(minStaging)
		if b == old {
			t.Fatal("the pool handed out the block a drain is reading")
		}
		for i := range b.b {
			b.b[i] = 'z'
		}
	}
	if !bytes.Equal(snapshot, staged) {
		t.Fatal("the drain's snapshot was overwritten")
	}
	s.endDrainLocked()
	if s.st.retired != nil || s.st.draining {
		t.Fatal("the drain's end kept the retired block")
	}
}
