package transport

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
)

// cidStream issues a connection's own connection IDs without remembering
// them. RFC 9000 Section 5.1 requires that the same ID never be issued twice
// on a connection, for its whole life; checking each new ID against all the
// earlier ones would mean keeping every one, and capping how many a long
// connection may ever have. Instead the stream's IDs are a keyed pseudorandom
// permutation of a counter: distinct counter values give distinct IDs, so
// none repeats, and under a key that never leaves the connection they look
// random, so they stay unlinkable (Section 9.5). Memory is constant however
// many IDs the connection issues.
//
// The permutation is a ten-round Feistel network on the ID's bytes, with
// AES as its round function: the round count of NIST's FF1 (SP 800-38G),
// for margin on short IDs, where a Feistel network's generic bounds are
// weakest. It needs IDs of at least two bytes; a one-byte
// ID has only 256 values, and its connection keeps every one it issues.
type cidStream struct {
	// block is made on the first draw: a connection that never issues a
	// CID, such as one whose handshake doesn't finish, pays nothing.
	block  cipher.Block
	next   uint64 // the counter value the next ID permutes
	length int
	// in and f are the round function's buffers, kept here so they don't
	// escape to the heap through cipher.Block's interface on every round.
	in, f [aes.BlockSize]byte
	// accept, if set, restricts IDs to those it accepts, as a sharded
	// listener's do to the shard they route to. A rejected ID is skipped,
	// never issued, so the stream's IDs stay distinct.
	accept func([]byte) bool
}

const cidStreamRounds = 10

// cidStreamDraws bounds how many IDs one draw skips for accept: as many as
// generateShardCID draws for a listener of the most shards, so a shard's ID
// is all but certain to turn up, (1-1/256)^16384, about e^-64, to miss.
const cidStreamDraws = shardDrawBound * maxRequestedShards

func newCIDStream(length int, accept func([]byte) bool) (*cidStream, error) {
	if length < 2 || length > 20 {
		return nil, errors.New("quic: connection ID stream needs 2 to 20 bytes")
	}
	return &cidStream{length: length, accept: accept}, nil
}

// key makes the stream's random key, once.
func (s *cidStream) key() error {
	if s.block != nil {
		return nil
	}
	var key [16]byte
	if _, err := rand.Read(key[:]); err != nil {
		return err
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return err
	}
	s.block = block
	return nil
}

// remaining is how many counter values are left, at most the largest int.
func (s *cidStream) remaining() int {
	const maxInt = int(^uint(0) >> 1)
	if bits := 8 * s.length; bits < 63 {
		total := uint64(1) << bits
		if s.next >= total {
			return 0
		}
		// 2^32 and more don't fit a 32-bit int.
		return int(min(total-s.next, uint64(maxInt)))
	}
	return int(min(^uint64(0)-s.next, uint64(maxInt)))
}

// draw returns the next ID the stream may issue, skipping those accept
// rejects, or false when the counter is spent or cidStreamDraws IDs in a row
// were rejected.
func (s *cidStream) draw() ([]byte, bool, error) {
	if err := s.key(); err != nil {
		return nil, false, err
	}
	for range cidStreamDraws {
		if s.remaining() == 0 {
			return nil, false, nil
		}
		cid := s.permute(s.next)
		s.next++
		if s.accept == nil || s.accept(cid) {
			return cid, true, nil
		}
	}
	return nil, false, nil
}

// permute maps counter, as a big-endian ID-length value, through the
// Feistel network. Each round replaces one half with itself XORed with AES
// of the other half and the round number, which is invertible, so the whole
// is a permutation of the ID space whatever the halves' sizes.
func (s *cidStream) permute(counter uint64) []byte {
	out := make([]byte, s.length)
	var be [8]byte
	binary.BigEndian.PutUint64(be[:], counter)
	if s.length >= 8 {
		copy(out[s.length-8:], be[:])
	} else {
		copy(out, be[8-s.length:])
	}
	half := s.length / 2
	left, right := out[:half], out[half:]
	in, f := s.in[:], s.f[:]
	for round := range cidStreamRounds {
		// Alternate which half is changed, so after an even number of
		// rounds every byte has been mixed by every other.
		changed, source := left, right
		if round%2 == 1 {
			changed, source = right, left
		}
		clear(in)
		in[0], in[1] = byte(round), byte(s.length)
		copy(in[2:], source)
		s.block.Encrypt(f, in)
		for i := range changed {
			changed[i] ^= f[i]
		}
	}
	return out
}
