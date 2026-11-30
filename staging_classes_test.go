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
