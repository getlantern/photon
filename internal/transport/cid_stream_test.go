package transport

import (
	"bytes"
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
		cid, ok := s.draw()
		if !ok || len(cid) != 2 || seen[string(cid)] {
			t.Fatal("not a permutation at", len(seen), ok)
		}
		seen[string(cid)] = true
	}
	if _, ok := s.draw(); ok || s.remaining() != 0 {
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
			x, ok := a.draw()
			y, _ := b.draw()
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
		cid, ok := s.draw()
		if !ok || cid[0]%4 != 1 {
			t.Fatal("drew a rejected ID")
		}
	}
	none, _ := newCIDStream(8, func([]byte) bool { return false })
	if _, ok := none.draw(); ok {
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
