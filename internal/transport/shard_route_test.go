package transport

import (
	"bytes"
	"crypto/rand"
	"errors"
	"testing"
)

func longHeader(dcid, scid []byte) []byte {
	b := []byte{0xc0, 0, 0, 0, 1, byte(len(dcid))}
	b = append(b, dcid...)
	b = append(b, byte(len(scid)))
	b = append(b, scid...)
	return append(b, make([]byte, 40)...)
}

func shortHeader(dcid []byte) []byte {
	return append(append([]byte{0x40}, dcid...), make([]byte, 40)...)
}

func randomCID(t testing.TB, n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

// Every packet of one connection reaches the shard that admitted it: the
// client's Initial and 0-RTT by the DCID it chose, and its Handshake and 1-RTT
// packets by the server's SCID, which the admitting shard drew to hash back
// to itself (RFC 9000 §7.2 has the client switch to it).
func TestShardRouteKeepsConnectionOnOneShard(t *testing.T) {
	for _, cidLen := range []int{2, 4, 8, 20} {
		r := newShardRouter(8, cidLen)
		for range 200 {
			clientDCID := randomCID(t, 8+cidLen%4)
			admitting, ok := r.route(longHeader(clientDCID, randomCID(t, 8)))
			if !ok {
				t.Fatal("client Initial didn't route")
			}
			if s, _ := r.route(longHeader(clientDCID, nil)); s != admitting {
				t.Fatal("0-RTT under the client's DCID left the admitting shard")
			}
			scid, err := r.generateShardCID(cidLen, admitting, nil)
			if err != nil {
				t.Fatal(err)
			}
			if s, _ := r.route(longHeader(scid, nil)); s != admitting {
				t.Fatalf("length %d: Handshake under the server's SCID went to %d, want %d", cidLen, s, admitting)
			}
			if s, _ := r.route(shortHeader(scid)); s != admitting {
				t.Fatalf("length %d: 1-RTT under the server's SCID went to %d, want %d", cidLen, s, admitting)
			}
		}
	}
}

// Random client IDs spread evenly across shards, and the spread depends on
// the listener's seed, so a client can't aim at a shard.
func TestShardRouteSpreadsAndIsKeyed(t *testing.T) {
	const n, draws = 8, 80000
	r := newShardRouter(n, 8)
	counts := make([]int, n)
	for range draws {
		s, _ := r.route(shortHeader(randomCID(t, 8)))
		counts[s]++
	}
	for s, c := range counts {
		if want := draws / n; c < want*9/10 || c > want*11/10 {
			t.Fatalf("shard %d got %d of %d, want %d ± 10%%", s, c, draws, want)
		}
	}
	other := newShardRouter(n, 8)
	agree := 0
	for range 1000 {
		cid := randomCID(t, 8)
		if r.shardOf(cid) == other.shardOf(cid) {
			agree++
		}
	}
	if agree > 250 { // independent seeds agree about 1 time in n
		t.Fatalf("two listeners' seeds agreed on %d of 1000 IDs", agree)
	}
}

// An issued ID is a full, unmodified draw: no bits are reserved for the
// shard, so every byte position still varies.
func TestGenerateShardCIDKeepsAllBitsRandom(t *testing.T) {
	r := newShardRouter(16, 4)
	seen := make([]map[byte]bool, 4)
	for i := range seen {
		seen[i] = map[byte]bool{}
	}
	for range 400 {
		cid, err := r.generateShardCID(4, 3, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(cid) != 4 || r.shardOf(cid) != 3 {
			t.Fatal("wrong length or shard")
		}
		for i, b := range cid {
			seen[i][b] = true
		}
	}
	for i, s := range seen {
		if len(s) < 100 {
			t.Fatalf("byte %d took only %d values in 400 IDs", i, len(s))
		}
	}
}

// A custom generator is drawn from as it is, and one that can't reach the
// shard (here, a constant) fails after the bound rather than looping.
func TestGenerateShardCIDCustomGenerator(t *testing.T) {
	r := newShardRouter(4, 8)
	var calls int
	gen := func() ([]byte, error) { calls++; return randomCID(t, 8), nil }
	for shard := range 4 {
		cid, err := r.generateShardCID(8, shard, gen)
		if err != nil || r.shardOf(cid) != shard {
			t.Fatal(shard, err)
		}
	}
	constant := bytes.Repeat([]byte{7}, 8)
	stuck := r.shardOf(constant)
	calls = 0
	_, err := r.generateShardCID(8, (stuck+1)%4, func() ([]byte, error) { calls++; return constant, nil })
	if !errors.Is(err, errShardDraws) || calls != shardDrawBound*4 {
		t.Fatalf("constant generator: %v after %d draws, want errShardDraws after %d", err, calls, shardDrawBound*4)
	}
	if _, err := r.generateShardCID(8, 4, nil); err == nil {
		t.Fatal("shard out of range accepted")
	}
}

// Zero-length IDs can't route by ID, so they always get one shard; otherwise
// a request is honoured and the default is GOMAXPROCS capped at maxShards.
func TestShardCount(t *testing.T) {
	if shardCount(8, 0) != 1 || shardCount(8, 1) != 1 {
		t.Fatal("IDs shorter than two bytes got more than one shard")
	}
	if shardCount(5, 8) != 5 {
		t.Fatal("explicit shard count ignored")
	}
	if n := shardCount(0, 8); n < 1 || n > maxShards {
		t.Fatalf("default shard count %d", n)
	}
	r := newShardRouter(1, 8)
	if s, ok := r.route(shortHeader(randomCID(t, 8))); !ok || s != 0 {
		t.Fatal("one shard must take everything")
	}
}

// Datagrams too short for their header's ID don't route, and nothing panics.
func TestShardRouteRejectsTruncated(t *testing.T) {
	r := newShardRouter(4, 8)
	for _, b := range [][]byte{nil, {0x40}, {0x40, 1, 2}, {0xc0, 0, 0, 0, 1}, {0xc0, 0, 0, 0, 1, 21}, {0xc0, 0, 0, 0, 1, 8, 1, 2}, {0xc0, 0xff, 0, 0, 1, 255, 1}} {
		if _, ok := r.route(b); ok {
			t.Fatalf("%x routed", b)
		}
	}
}

func FuzzShardRoute(f *testing.F) {
	f.Add(longHeader([]byte{1, 2, 3, 4, 5, 6, 7, 8}, nil))
	f.Add(shortHeader([]byte{1, 2, 3, 4}))
	f.Add([]byte{0xc0, 0, 0, 0, 1, 20})
	r := newShardRouter(8, 4)
	f.Fuzz(func(t *testing.T, b []byte) {
		s, ok := r.route(b)
		if ok && (s < 0 || s >= 8) {
			t.Fatalf("shard %d out of range", s)
		}
		if again, ok2 := r.route(b); again != s || ok2 != ok {
			t.Fatal("routing isn't deterministic")
		}
	})
}

// Routing reads RFC 8999's version-independent long header, so a datagram of
// any version routes the same way, including an unknown version with a
// destination ID longer than 20 bytes, which a shard answers with Version
// Negotiation. Packets coalesced in one datagram share a destination ID
// (RFC 9000 §12.2), so routing on the first is enough.
func TestShardRouteAnyVersion(t *testing.T) {
	r := newShardRouter(8, 8)
	dcid := randomCID(t, 8)
	want := r.shardOf(dcid)
	for _, version := range [][4]byte{{0, 0, 0, 1}, {0x6b, 0x33, 0x43, 0xcf}, {0x1a, 0x2a, 0x3a, 0x4a}} {
		b := longHeader(dcid, randomCID(t, 8))
		copy(b[1:5], version[:])
		if s, ok := r.route(b); !ok || s != want {
			t.Fatalf("version %x routed to %d, %v; want %d", version, s, ok, want)
		}
	}
	long := randomCID(t, 255)
	b := append([]byte{0xc0, 0x1a, 0x2a, 0x3a, 0x4a, 255}, long...)
	b = append(b, make([]byte, 1200)...)
	if s, ok := r.route(b); !ok || s != r.shardOf(long) {
		t.Fatal("a 255-byte destination ID from another version didn't route")
	}
	coalesced := append(longHeader(dcid, nil), longHeader(randomCID(t, 8), nil)...)
	if s, _ := r.route(coalesced); s != want {
		t.Fatal("coalesced datagram routed by a later packet")
	}
}

// IDs shorter than two bytes get one shard, in shardCount and in the router
// itself (with 1-byte IDs and many shards, a shard could hash from none of
// the 256 values); every shard is reachable from 2-byte IDs even at the cap;
// and an explicit shard count is capped.
func TestShardRouterShortIDsAndCap(t *testing.T) {
	for _, length := range []int{0, 1} {
		if r := newShardRouter(8, length); r.n != 1 {
			t.Fatalf("%d-byte router has %d shards", length, r.n)
		}
		if n := shardCount(8, length); n != 1 {
			t.Fatalf("%d-byte IDs got %d shards", length, n)
		}
		r := newShardRouter(8, length)
		if _, err := r.generateShardCID(length, 0, nil); err != nil {
			t.Fatalf("%d-byte ID generation: %v", length, err)
		}
	}
	r := newShardRouter(maxRequestedShards, 2)
	for shard := range maxRequestedShards {
		if _, err := r.generateShardCID(2, shard, nil); err != nil {
			t.Fatalf("shard %d unreachable from 2-byte IDs: %v", shard, err)
		}
	}
	if shardCount(100000, 8) != maxRequestedShards {
		t.Fatal("explicit shard count not capped")
	}
}
