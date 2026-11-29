// Package handshake connects QUIC CRYPTO streams to Go's TLS 1.3 implementation.
package handshake

import (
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
type reassembler struct {
	data    []byte
	present []bool
	next    uint64
	limit   int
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
	data, present := make([]byte, size), make([]bool, size)
	for k := range old {
		offset := r.next + uint64(k)
		if i := offset % uint64(old); r.present[i] {
			j := offset % uint64(size)
			data[j], present[j] = r.data[i], true
		}
	}
	r.data, r.present = data, present
}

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
	r.ensure(int(end - r.next))
	if offset < r.next {
		b = b[r.next-offset:]
		offset = r.next
	}
	// Check for contradictions before changing any buffered state.
	for i, v := range b {
		j := (offset + uint64(i)) % uint64(len(r.data))
		if r.present[j] && r.data[j] != v {
			return ErrCryptoConflict
		}
	}
	for i, v := range b {
		j := (offset + uint64(i)) % uint64(len(r.data))
		r.data[j], r.present[j] = v, true
	}
	return nil
}

func (r *reassembler) pop() []byte {
	var out []byte
	for len(out) < len(r.data) {
		i := r.next % uint64(len(r.data))
		if !r.present[i] {
			break
		}
		out = append(out, r.data[i])
		r.present[i] = false
		r.next++
	}
	return out
}
