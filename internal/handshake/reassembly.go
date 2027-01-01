// Package handshake connects QUIC CRYPTO streams to Go's TLS 1.3 implementation.
package handshake

import (
	"bytes"
	"errors"

	"github.com/getlantern/photon/internal/wire"
)

var (
	ErrCryptoBuffer   = errors.New("quic: CRYPTO reassembly window exceeded")
	ErrCryptoConflict = errors.New("quic: conflicting CRYPTO data")
)

// reassembler uses a bounded circular window. Memory is independent of offsets,
// duplication, fragmentation, or attacker-controlled gaps, and bounded by
// limit. Delivered bytes are discarded; retransmissions entirely before next
// are ignored. The ring starts empty and doubles, up to limit, to cover the
// span from next to the end of the data received: a handshake's CRYPTO
// stream is a few KB, so most connections never allocate the whole window.
// Data that arrives in order skips the ring, as most does.
type reassembler struct {
	ready    []byte // in order, for pop to deliver: all before next
	data     []byte
	present  []byte // 1 for each byte of data that is buffered
	buffered int    // how many are
	next     uint64
	limit    int
}

// minReassemblyRing is the ring's first size.
const minReassemblyRing = 1024

func newReassembler(limit int) *reassembler {
	return &reassembler{limit: limit}
}

// ensure grows the ring to cover span bytes from next, keeping every buffered
// byte at its offset. Buffered bytes lie within [next, next+len(data)).
func (r *reassembler) ensure(span int) {
	old := len(r.data)
	if span <= old {
		return
	}
	size := max(minReassemblyRing, old)
	for size < span {
		size *= 2
	}
	size = min(size, r.limit)
	data, present := make([]byte, size), make([]byte, size)
	for k := 0; k < old && r.buffered > 0; {
		i, j := r.at(k), int((r.next+uint64(k))%uint64(size))
		n := min(old-k, old-i, size-j)
		copy(data[j:j+n], r.data[i:i+n])
		copy(present[j:j+n], r.present[i:i+n])
		k += n
	}
	r.data, r.present = data, present
}

// at is where in the ring the byte k past next belongs.
func (r *reassembler) at(k int) int { return int((r.next + uint64(k)) % uint64(len(r.data))) }

func (r *reassembler) push(offset uint64, b []byte) error {
	if offset > wire.MaxVarint || uint64(len(b)) > wire.MaxVarint-offset {
		return wire.ErrVarintRange
	}
	if len(b) == 0 {
		return nil
	}
	end := offset + uint64(len(b))
	if end <= r.next {
		return nil
	}
	if end-r.next > uint64(r.limit) {
		return ErrCryptoBuffer
	}
	if offset < r.next {
		b = b[r.next-offset:]
		offset = r.next
	}
	if offset == r.next && r.buffered == 0 {
		r.ready = append(r.ready, b...)
		r.next = end
		return nil
	}
	r.ensure(int(end - r.next))
	// b's place in the ring, in two parts if it wraps.
	start := r.at(int(offset - r.next))
	first := min(len(b), len(r.data)-start)
	// Check for contradictions before changing any buffered state.
	if r.conflicts(start, b[:first]) || r.conflicts(0, b[first:]) {
		return ErrCryptoConflict
	}
	r.store(start, b[:first])
	r.store(0, b[first:])
	return nil
}

// conflicts reports whether b differs from bytes buffered from i on.
func (r *reassembler) conflicts(i int, b []byte) bool {
	data, present := r.data[i:i+len(b)], r.present[i:i+len(b)]
	if bytes.IndexByte(present, 1) < 0 {
		return false
	}
	for k, v := range b {
		if present[k] == 1 && data[k] != v {
			return true
		}
	}
	return false
}

func (r *reassembler) store(i int, b []byte) {
	copy(r.data[i:], b)
	present := r.present[i : i+len(b)]
	for k := range present {
		r.buffered += int(1 - present[k])
		present[k] = 1
	}
}

// pop returns what has arrived in order since the last pop. The caller keeps it.
func (r *reassembler) pop() []byte {
	out := r.ready
	r.ready = nil
	for r.buffered > 0 {
		i := r.at(0)
		n := bytes.IndexByte(r.present[i:], 0)
		if n < 0 {
			n = len(r.present) - i
		}
		if n == 0 {
			break
		}
		out = append(out, r.data[i:i+n]...)
		clear(r.present[i : i+n])
		r.buffered -= n
		r.next += uint64(n)
	}
	return out
}
