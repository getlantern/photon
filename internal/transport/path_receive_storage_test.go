package transport

import (
	"bytes"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// The path engine decodes every packet into the connection's receive
// storage, so whatever dispatch keeps from one packet must be a copy: here,
// DATAGRAM payloads and stream data, each read only after later packets
// have been decoded over the storage they arrived in.
func TestPathReceiveStorageKeepsCopies(t *testing.T) {
	c, peer, e := batchTestPair(t, wire.Version1, true)
	local, remote := netip.MustParseAddrPort("127.0.0.1:5000"), netip.MustParseAddrPort("127.0.0.1:443")
	peer.config.EnableMigration = true
	owner, err := newNetworkOwner(peer, remote, local)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(200, 0)
	if err := owner.activate(now); err != nil || peer.multipath == nil {
		t.Fatal("peer not on the path engine", err)
	}
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	var want [][]byte
	var stream []byte
	for i := range 4 {
		d := bytes.Repeat([]byte{byte('a' + i)}, 200)
		want = append(want, d)
		if err := c.SendDatagram(d); err != nil {
			t.Fatal(err)
		}
		s := bytes.Repeat([]byte{byte('A' + i)}, 300)
		stream = append(stream, s...)
		if _, err := c.WriteStream(id, s, false); err != nil {
			t.Fatal(err)
		}
		for {
			out, err := e.NextDatagram(now)
			if err != nil {
				t.Fatal(err)
			}
			if out == nil {
				break
			}
			if err := owner.receive(out.Data, remote, local, now); err != nil {
				t.Fatal(err)
			}
		}
		now = now.Add(time.Millisecond)
	}
	if cap(peer.received.plain) == 0 {
		t.Fatal("the receive storage was not used")
	}
	for i, w := range want {
		got, err := peer.ReceiveDatagram()
		if err != nil || !bytes.Equal(got, w) {
			t.Fatalf("datagram %d = %q, %v; want %q", i, got, err, w)
		}
	}
	read := make([]byte, 2*len(stream))
	n, err := peer.ReadStream(id, read)
	if err != nil || !bytes.Equal(read[:n], stream) {
		t.Fatalf("stream = %q, %v; want %q", read[:n], err, stream)
	}
	// Teardown releases the storage, as it does the base path's.
	plain, frames := peer.received.plain[:cap(peer.received.plain)], peer.received.frames[:cap(peer.received.frames)]
	peer.releaseTransportBuffers()
	if peer.received.plain != nil || peer.received.frames != nil || peer.received.cid != nil || peer.received.packet.packet.frames != nil {
		t.Fatal("cleanup kept the receive storage")
	}
	if !bytes.Equal(plain, make([]byte, len(plain))) {
		t.Fatal("cleanup left plaintext in the receive storage")
	}
	for i, f := range frames {
		if f != nil {
			t.Fatalf("cleanup left frame %d", i)
		}
	}
}
