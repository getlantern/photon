package transport

import (
	"bytes"
	"io"
	"testing"

	"github.com/getlantern/photon/internal/wire"
)

func TestDecodeStorageDoesNotEscapeReceive(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		t.Run(vName(v), func(t *testing.T) {
			p := streamParameters()
			p.MaxDatagramFrameSize = 65535
			client, server := testPair(t, v, p)
			drivePair(t, client, server, false, false)
			id, err := client.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			want := bytes.Repeat([]byte("retained stream"), 100)
			writeAll(t, client, id, want)
			drivePair(t, client, server, true, true)
			if err := client.SendDatagram([]byte("retained datagram")); err != nil {
				t.Fatal(err)
			}
			drivePair(t, client, server, true, false)
			if len(server.decodeScratch) == 0 {
				t.Fatal("decode storage not used")
			}
			for i := range server.decodeScratch {
				server.decodeScratch[i] = 0xff
			}
			got := make([]byte, len(want)+1)
			n, err := server.ReadStream(id, got)
			if err != io.EOF || !bytes.Equal(got[:n], want) {
				t.Fatal("stream aliases decode storage", n, err)
			}
			datagram, err := server.ReceiveDatagram()
			if err != nil || string(datagram) != "retained datagram" {
				t.Fatal("datagram aliases decode storage", err)
			}
			if cap(server.decodeFrames) == 0 {
				t.Fatal("decoded frames not kept for reuse")
			}
			saved := server.decodeScratch
			server.releaseTransportBuffers()
			if server.decodeScratch != nil || !bytes.Equal(saved, make([]byte, len(saved))) {
				t.Fatal("cleanup retained plaintext storage")
			}
			if server.decodeFrames != nil {
				t.Fatal("cleanup retained decoded frames")
			}
		})
	}
}

// The base path decodes each packet's frames into one reused slice, not a
// new one per packet: two packets in turn leave the same array.
func TestDecodeFramesReused(t *testing.T) {
	p := streamParameters()
	client, server := testPair(t, wire.Version1, p)
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, client, id, bytes.Repeat([]byte{1}, 3000))
	drivePair(t, client, server, true, true)
	if cap(server.decodeFrames) == 0 {
		t.Fatal("decoded frames not kept for reuse")
	}
	first := &server.decodeFrames[:1][0]
	id2, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, client, id2, bytes.Repeat([]byte{2}, 3000))
	drivePair(t, client, server, true, true)
	if &server.decodeFrames[:1][0] != first {
		t.Fatal("a later packet's frames went into a new slice")
	}
}
