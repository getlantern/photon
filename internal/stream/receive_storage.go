package stream

import (
	"math/bits"
	"sync"
)

// ringStorage is a receive ring's bytes and occupancy bitmap, pooled by size
// class: a request/response stream drains, and drops its ring, once per
// call, so reusing rings saves an allocation of each per stream.
type ringStorage struct {
	data    []byte
	present []uint64
}

// ringClasses pools rings of minReceiveStorage << i bytes. Larger rings, and
// sizes off the classes (a capacity that isn't a power of two), aren't pooled.
const ringClasses = 8 // 512 B to 64 KiB

var ringPools [ringClasses]sync.Pool

// ringClass returns size's pool index, or -1.
func ringClass(size int) int {
	if size < minReceiveStorage || size&(size-1) != 0 {
		return -1
	}
	class := bits.TrailingZeros(uint(size)) - bits.TrailingZeros(uint(minReceiveStorage))
	if class >= ringClasses {
		return -1
	}
	return class
}

// getRing returns storage for a ring of size bytes with an empty bitmap. Its
// bytes may hold an earlier stream's data; only bytes the bitmap marks
// present are ever read.
func getRing(size int) *ringStorage {
	if class := ringClass(size); class >= 0 {
		if s, ok := ringPools[class].Get().(*ringStorage); ok {
			return s
		}
	}
	return &ringStorage{data: make([]byte, size), present: make([]uint64, (size+63)/64)}
}

// putRing returns storage no ring refers to any more.
func putRing(s *ringStorage) {
	if s == nil {
		return
	}
	if class := ringClass(len(s.data)); class >= 0 {
		clear(s.present)
		ringPools[class].Put(s)
	}
}

// releaseStorageLocked drops the ring, returning its storage to the pool.
// Reads copy out under the lock, so nothing else refers to it.
func (r *Receive) releaseStorageLocked() {
	putRing(r.storage)
	r.storage, r.data, r.present = nil, nil, nil
	r.inOrder, r.outOfOrder = 0, 0
	r.noteHeldUpLocked()
}
