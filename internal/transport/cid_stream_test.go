package transport

import (
	"bytes"
	"encoding/binary"
	"net/netip"
	"slices"
	"testing"

	"github.com/getlantern/photon/internal/wire"
)

// A two-byte stream issues every one of the 65,536 IDs once, then is spent:
// the Feistel network is a permutation.
func TestCIDStreamIsAPermutation(t *testing.T) {
	s, err := newCIDStream(2, nil)
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool, 1<<16)
	for range 1 << 16 {
		cid, ok, _ := s.draw()
		if !ok || len(cid) != 2 || seen[string(cid)] {
			t.Fatal("not a permutation at", len(seen), ok)
		}
		seen[string(cid)] = true
	}
	if _, ok, _ := s.draw(); ok || s.remaining() != 0 {
		t.Fatal("drew past the ID space")
	}
}

// Odd and long lengths give distinct IDs of the right length, and two
// connections' streams, under different keys, give different ones.
func TestCIDStreamDistinctAndKeyed(t *testing.T) {
	for _, length := range []int{3, 4, 8, 20} {
		a, err := newCIDStream(length, nil)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := newCIDStream(length, nil)
		seen := map[string]bool{}
		same := 0
		for range 50000 {
			x, ok, _ := a.draw()
			y, _, _ := b.draw()
			if !ok || len(x) != length || seen[string(x)] {
				t.Fatal("repeated or short ID", length, len(seen))
			}
			seen[string(x)] = true
			if bytes.Equal(x, y) {
				same++
			}
		}
		if same > 50 {
			t.Fatal("two keys gave the same IDs", length, same)
		}
	}
	if _, err := newCIDStream(1, nil); err == nil {
		t.Fatal("one-byte stream")
	}
}

// With accept, only accepted IDs are drawn; rejected ones are skipped, and
// a filter that accepts nothing ends the draw.
func TestCIDStreamAccept(t *testing.T) {
	s, err := newCIDStream(8, func(cid []byte) bool { return cid[0]%4 == 1 })
	if err != nil {
		t.Fatal(err)
	}
	for range 1000 {
		cid, ok, _ := s.draw()
		if !ok || cid[0]%4 != 1 {
			t.Fatal("drew a rejected ID")
		}
	}
	none, _ := newCIDStream(8, func([]byte) bool { return false })
	if _, ok, _ := none.draw(); ok {
		t.Fatal("drew with nothing accepted")
	}
}

// A connection with a stream issues and retires CIDs far past the 4,096 a
// remembered registry allows, never repeating one, and remembers only the
// handshake's.
func TestLocalIDStreamOutlivesRememberedBound(t *testing.T) {
	l := newLocalIDs([]byte("initial0"))
	stream, err := newCIDStream(8, nil)
	if err != nil {
		t.Fatal(err)
	}
	l.ids.stream = stream
	seen := map[string]bool{"initial0": true}
	for range 3 * rememberedIDs {
		frames, err := l.issue(2)
		if err != nil || len(frames) != 1 {
			t.Fatal("issue", len(seen), len(frames), err)
		}
		f := frames[0]
		if seen[string(f.ConnectionID)] {
			t.Fatal("reissued a CID")
		}
		seen[string(f.ConnectionID)] = true
		l.markSent(f.Sequence)
		if retired, err := l.retire(f.Sequence, []byte("initial0")); err != nil || !retired {
			t.Fatal("retire", err)
		}
	}
	if len(l.ids.issued) != 1 {
		t.Fatal("stream CIDs remembered", len(l.ids.issued))
	}
}

// A stream ID equal to a CID issued outside the stream is skipped.
func TestLocalIDStreamSkipsRememberedCID(t *testing.T) {
	stream, err := newCIDStream(8, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.key(); err != nil {
		t.Fatal(err)
	}
	first := stream.permute(0)
	l := newLocalIDs(first)
	l.ids.stream = stream
	frames, err := l.issue(2)
	if err != nil || len(frames) != 1 || bytes.Equal(frames[0].ConnectionID, first) || !bytes.Equal(frames[0].ConnectionID, stream.permute(1)) {
		t.Fatal("reissued the handshake CID", frames, err)
	}
}

// Photon's own CIDs come from a stream; an application's generator keeps
// its CIDs remembered; a sharded listener's filter applies to the stream.
func TestConnCIDStreamChoice(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	if client.localIDs.ids.stream == nil || server.localIDs.ids.stream == nil {
		t.Fatal("photon's own CIDs without a stream")
	}
	config := client.config
	config.GenerateConnectionID = func() ([]byte, error) { return bytes.Repeat([]byte{7}, len(config.LocalCID)), nil }
	custom, err := NewConn(config)
	if err != nil {
		t.Fatal(err)
	}
	if custom.localIDs.ids.stream != nil {
		t.Fatal("an application generator's CIDs from a stream")
	}
	config.shardCID = func(cid []byte) bool { return cid[0] == 3 }
	sharded, err := NewConn(config)
	if err != nil {
		t.Fatal(err)
	}
	if sharded.localIDs.ids.stream == nil || sharded.localIDs.ids.stream.accept == nil {
		t.Fatal("a sharded listener's CIDs not from a filtered stream")
	}
}

// Through real rotations, a connection keeps getting fresh CIDs from its
// peer past the 4,096 a remembered registry allowed, every one new.
func TestEngineCIDRotationOutlivesRememberedBound(t *testing.T) {
	if testing.Short() {
		t.Skip("rotates past the remembered bound")
	}
	client, server := testPair(t, 1)
	drivePair(t, client, server, false, false)
	seen := map[string]bool{}
	for round := 0; round < rememberedIDs+200; round++ {
		if err := client.RotatePeerID(); err != nil {
			t.Fatal("round", round, err)
		}
		drivePair(t, client, server, true, false)
		if seen[string(client.peerCID)] {
			t.Fatal("server reissued a CID at round", round)
		}
		seen[string(client.peerCID)] = true
		if !server.localIDs.accept(client.peerCID) {
			t.Fatal("rotated CID not routed at round", round)
		}
	}
	if n := len(server.localIDs.ids.issued); n > 2 {
		t.Fatal("server remembered its stream CIDs", n)
	}
}

// unpermute inverts cidStream.permute: the rounds undone in reverse order.
func unpermute(s *cidStream, cid []byte) []byte {
	out := bytes.Clone(cid)
	half := s.length / 2
	left, right := out[:half], out[half:]
	var in, f [16]byte
	for round := cidStreamRounds - 1; round >= 0; round-- {
		changed, source := left, right
		if round%2 == 1 {
			changed, source = right, left
		}
		in = [16]byte{byte(round), byte(s.length)}
		copy(in[2:], source)
		s.block.Encrypt(f[:], in[:])
		for i := range changed {
			changed[i] ^= f[i]
		}
	}
	return out
}

// For every length, permute inverts back to the counter's encoding at the
// counters where its bytes carry: so counters past 2^16, which the draws
// above never reach, map to distinct IDs too.
func TestCIDStreamInvertsAtBoundaries(t *testing.T) {
	counters := []uint64{0, 1, 255, 256, 1<<16 - 1, 1 << 16, 1<<24 + 5, 1<<32 - 1, 1<<40 + 7, 1<<56 - 1, ^uint64(0) - 1}
	for length := 2; length <= 20; length++ {
		s, err := newCIDStream(length, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.key(); err != nil {
			t.Fatal(err)
		}
		for _, counter := range counters {
			if length < 8 && counter>>(8*length) != 0 {
				continue
			}
			want := make([]byte, length)
			var be [8]byte
			binary.BigEndian.PutUint64(be[:], counter)
			if length >= 8 {
				copy(want[length-8:], be[:])
			} else {
				copy(want, be[8-length:])
			}
			cid := s.permute(counter)
			if got := unpermute(s, cid); !bytes.Equal(got, want) {
				t.Fatal("not invertible", length, counter)
			}
		}
	}
}

// The key is made on the first draw, not for every connection, and a draw
// allocates only the ID it returns.
func TestCIDStreamCost(t *testing.T) {
	s, err := newCIDStream(8, nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.block != nil {
		t.Fatal("key made before any draw")
	}
	if _, _, err := s.draw(); err != nil || s.block == nil {
		t.Fatal("no key after a draw", err)
	}
	if allocs := testing.AllocsPerRun(100, func() { s.draw() }); allocs > 1 {
		t.Fatal("allocations per draw", allocs)
	}
}

// CIDs advertised for several paths, all drawn from the connection's one
// stream, are distinct from each other and from path zero's.
func TestMultipathStreamCIDsDistinct(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	p := c.multipath
	if p.localTemplate.ids.stream == nil {
		t.Fatal("no stream")
	}
	seen := map[string]uint64{}
	note := func(id uint64, l *localIDs) {
		for _, cid := range l.active {
			if other, dup := seen[string(cid.cid)]; dup && other != id {
				t.Fatal("CID on paths", other, "and", id)
			}
			seen[string(cid.cid)] = id
		}
	}
	for id, state := range p.all() {
		note(id, state.local)
	}
	for id := uint64(2); id <= min(p.localMax, p.peerMax); id++ {
		if p.paths[id] != nil {
			continue
		}
		if err := c.advertisePathCIDs(id); err != nil {
			t.Fatal(id, err)
		}
		note(id, p.paths[id].local)
	}
	if len(seen) < 6 {
		t.Fatal("too few CIDs to compare", len(seen))
	}
}

// A fresh stream of every length has IDs left, as many as an int holds: on
// a 32-bit platform, 2^32 and more must not truncate to none.
func TestCIDStreamRemaining(t *testing.T) {
	const maxInt = int(^uint(0) >> 1)
	for length := 2; length <= 20; length++ {
		s, err := newCIDStream(length, nil)
		if err != nil {
			t.Fatal(err)
		}
		want := maxInt
		if bits := 8 * length; bits < 63 && uint64(1)<<bits <= uint64(maxInt) {
			want = int(uint64(1) << bits)
		}
		if got := s.remaining(); got != want {
			t.Fatal("remaining", length, got, want)
		}
	}
}

// holdingRouter is a router in which another connection holds each CID
// held accepts.
func holdingRouter(t *testing.T, held func(cid []byte) bool, length int) *Router {
	t.Helper()
	r, err := NewRouter(length, 10)
	if err != nil {
		t.Fatal(err)
	}
	other := &Conn{}
	if length == 1 {
		for v := range 256 {
			if cid := []byte{byte(v)}; held(cid) {
				r.ids[string(cid)] = other
			}
		}
	}
	return r
}

// A stream ID another connection on the endpoint holds is skipped: issuing
// it would fail the router's sync and close this connection.
func TestLocalIDStreamSkipsTakenCID(t *testing.T) {
	stream, err := newCIDStream(8, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.key(); err != nil {
		t.Fatal(err)
	}
	held := stream.permute(0)
	r := holdingRouter(t, nil, 8)
	r.ids[string(held)] = &Conn{}
	l := newLocalIDs([]byte("initial0"))
	l.ids.stream = stream
	l.ids.addRouter(r, &Conn{})
	frames, err := l.issue(2)
	if err != nil || len(frames) != 1 || bytes.Equal(frames[0].ConnectionID, held) || !bytes.Equal(frames[0].ConnectionID, stream.permute(1)) {
		t.Fatal("issued a CID another connection holds", frames, err)
	}
}

// A connection registered with several routers, as a network owner with
// several sockets is, skips a CID any of them holds: the first one too.
func TestCIDTakenInAnyRouter(t *testing.T) {
	first := holdingRouter(t, nil, 8)
	second := holdingRouter(t, nil, 8)
	first.ids["held0000"] = &Conn{}
	r := newCIDRegistry([]byte("initial0"))
	owner := &Conn{}
	r.addRouter(first, owner)
	r.addRouter(second, owner)
	if !r.taken([]byte("held0000")) || r.taken([]byte("free0000")) {
		t.Fatal("taken across routers")
	}
	r.removeRouter(first)
	if r.taken([]byte("held0000")) {
		t.Fatal("a deregistered router still answered")
	}
}

// The router reports a CID another connection holds as taken, not one the
// asking connection holds; it registers with a connection's registry only
// once its sync succeeds, and deregisters on Remove.
func TestRouterCIDTaken(t *testing.T) {
	c1, s1 := testPair(t, wire.Version1)
	r, _ := NewRouter(8, 10)
	if err := r.Add(s1, netip.MustParseAddrPort("192.0.2.1:1234")); err != nil {
		t.Fatal(err)
	}
	drivePair(t, c1, s1, false, false)
	if err := r.Sync(s1); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(s1.localIDs.ids.routers, r) {
		t.Fatal("router not registered")
	}
	// The handshake CID, fixed: a random stream CID could share the foreign
	// prefix below.
	held := s1.config.LocalCID
	if !s1.localIDs.accept(held) {
		t.Fatal("handshake CID not active")
	}
	other, _ := testPair(t, wire.Version1)
	if !r.cidTaken(other, held) || r.cidTaken(s1, held) || r.cidTaken(other, []byte("unheld00")) {
		t.Fatal("cidTaken", r.cidTaken(other, held), r.cidTaken(s1, held))
	}
	// Through the registry: a foreign route's prefix covers an ID, and the
	// connection's own ID isn't taken.
	r.foreignIDs = map[string]*handoffRoute{"zz": nil}
	if !s1.localIDs.ids.taken([]byte("zz123456")) || s1.localIDs.ids.taken(held) || s1.localIDs.ids.taken([]byte("ab123456")) {
		t.Fatal("registry check", s1.localIDs.ids.taken([]byte("zz123456")), s1.localIDs.ids.taken(held))
	}
	r.Remove(s1)
	if slices.Contains(s1.localIDs.ids.routers, r) {
		t.Fatal("Remove left the router registered")
	}
	// A failed Add leaves nothing registered: the caller still owns the
	// connection and may drive it off the router's goroutine.
	c2, s2 := testPair(t, wire.Version1)
	_ = c2
	r2, _ := NewRouter(8, 10)
	r2.ids[string(s2.config.OriginalDCID)] = &Conn{}
	s2.localIDs.ids.addRouter(r2, s2) // as admission registers it first
	if err := r2.Add(s2, netip.MustParseAddrPort("192.0.2.1:1235")); err == nil {
		t.Fatal("colliding Add accepted")
	}
	if slices.Contains(s2.localIDs.ids.routers, r2) {
		t.Fatal("failed Add left the router registered")
	}
}

// Admission registers the endpoint's router before the admitting Initial
// can issue a CID: NewConn registers config.admissionRouter at once.
func TestAdmissionRouterRegisteredAtCreation(t *testing.T) {
	client, _ := testPair(t, wire.Version1)
	r, _ := NewRouter(8, 10)
	config := client.config
	config.admissionRouter = r
	c, err := NewConn(config)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(c.localIDs.ids.routers, r) || c.localIDs.ids.owner != c {
		t.Fatal("admission router not registered at creation")
	}
}

// One-byte IDs, photon's own random ones without a stream, skip IDs another
// connection holds too.
func TestOneByteCIDsSkipTaken(t *testing.T) {
	r := holdingRouter(t, func(cid []byte) bool { return cid[0]%2 == 1 }, 1)
	l := newLocalIDs([]byte{2})
	l.ids.addRouter(r, &Conn{})
	for range 20 {
		frames, err := l.issue(4)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range frames {
			if f.ConnectionID[0]%2 == 1 {
				t.Fatal("issued a taken one-byte CID", f.ConnectionID)
			}
			l.markSent(f.Sequence)
			if _, err := l.retire(f.Sequence, []byte{2}); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// Near exhaustion, a stream issues every value it has left, even after
// skipping one equal to a remembered CID: its own exhaustion stops it, not
// a budget that subtracts the skipped value again.
func TestStreamIssuesToExhaustionPastASkip(t *testing.T) {
	stream, err := newCIDStream(2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.key(); err != nil {
		t.Fatal(err)
	}
	stream.next = 1<<16 - 3
	handshake := stream.permute(stream.next) // the next value, remembered
	l := newLocalIDs(handshake)
	l.ids.stream = stream
	frames, err := l.issue(4)
	if err != nil || len(frames) != 2 {
		t.Fatal("issued", len(frames), "of the 2 values left", err)
	}
}

// The lifetime budget leaves out the remembered CIDs the stream may skip.
func TestStreamLifetimeLeavesOutRemembered(t *testing.T) {
	stream, err := newCIDStream(2, nil)
	if err != nil {
		t.Fatal(err)
	}
	l := newLocalIDs([]byte("ab"))
	l.ids.stream = stream
	l.ids.remember([]byte("cd"))
	if got, want := l.remainingLifetime(), 1<<16-2; got != want {
		t.Fatal("lifetime", got, want)
	}
}

// A stream whose every candidate is taken gives up after a bounded search,
// issuing nothing this round, rather than running on.
func TestStreamSkipSearchBounded(t *testing.T) {
	stream, err := newCIDStream(8, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := holdingRouter(t, nil, 8)
	r.foreignIDs = map[string]*handoffRoute{}
	for b := range 256 {
		r.foreignIDs[string([]byte{byte(b)})] = &handoffRoute{} // every first byte
	}
	l := newLocalIDs([]byte("initial0"))
	l.ids.stream = stream
	l.ids.addRouter(r, &Conn{})
	frames, err := l.issue(4)
	if err != nil || len(frames) != 0 || stream.next != cidStreamDraws {
		t.Fatal("unbounded or wrong", len(frames), stream.next, err)
	}
}

// A revoked foreign route's prefixes don't hold IDs: Sync prunes the route
// before checking, so issuance doesn't discard values Sync would accept.
func TestRevokedForeignRouteNotTaken(t *testing.T) {
	r := holdingRouter(t, nil, 8)
	route := &handoffRoute{}
	r.foreignIDs = map[string]*handoffRoute{"zz": route}
	if !r.cidTaken(&Conn{}, []byte("zz123456")) {
		t.Fatal("live foreign prefix not taken")
	}
	route.revoked.Store(true)
	if r.cidTaken(&Conn{}, []byte("zz123456")) {
		t.Fatal("revoked foreign prefix still taken")
	}
}

// Skipping a revoked route marks the router for pruning, so the next Sync
// drops the prefix rather than fail on it: revoke marks the route before the
// router.
func TestRevokedForeignRouteMarksPrune(t *testing.T) {
	r := holdingRouter(t, nil, 8)
	route := &handoffRoute{}
	route.revoked.Store(true)
	r.foreignIDs = map[string]*handoffRoute{"zz": route}
	r.forwardDirty.Store(false)
	if r.cidTaken(&Conn{}, []byte("zz123456")) || !r.forwardDirty.Load() {
		t.Fatal("revoked route skipped without marking the prune", r.forwardDirty.Load())
	}
}

// A path advertisement whose round skipped only taken IDs keeps the stream's
// progress, so the retry moves on to usable ones.
func TestAdvertisementKeepsSkipProgress(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	p := c.multipath
	stream := p.localTemplate.ids.stream
	if stream == nil {
		t.Fatal("no stream")
	}
	if err := stream.key(); err != nil {
		t.Fatal(err)
	}
	r := holdingRouter(t, nil, stream.length)
	other := &Conn{}
	for i := range uint64(cidStreamDraws) {
		r.ids[string(stream.permute(stream.next+i))] = other
	}
	p.localTemplate.ids.addRouter(r, c)
	start := stream.next
	if err := c.advertisePathCIDs(2); err != nil {
		t.Fatal(err)
	}
	if stream.next != start+cidStreamDraws {
		t.Fatal("the round's skips were rolled back", stream.next-start)
	}
	if err := c.advertisePathCIDs(2); err != nil {
		t.Fatal(err)
	}
	if p.paths[2] == nil || len(p.paths[2].local.active) == 0 {
		t.Fatal("retry didn't move past the skipped IDs")
	}
}
