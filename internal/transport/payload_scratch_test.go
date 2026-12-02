package transport

import (
	"bytes"
	"io"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

func TestPacketAndRetransmissionOwnPayload(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		client, server := testPair(t, v, streamParameters())
		drivePair(t, client, server, false, false)
		first := bytes.Repeat([]byte{0x31}, 700)
		second := bytes.Repeat([]byte{0x72}, 600)
		for _, payload := range [][]byte{first, second} {
			id, err := client.OpenStream(true)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := client.WriteStream(id, payload, true); err != nil || n != len(payload) {
				t.Fatal(n, err)
			}
		}
		packets := drain(t, client, time.Unix(1000, 0))
		for i := range client.payloadScratch {
			client.payloadScratch[i] = 0xee
		}
		// Both protected output and retained STREAM payloads must be independent of
		// the overwritten scratch, including when another packet was serialized.
		streams := 0
		for _, item := range client.spaces[applicationSpace].sent.all() {
			if frame, ok := item.frame.(wire.StreamFrame); ok {
				streams++
				expected := first
				if frame.StreamID == 6 {
					expected = second
				}
				if !bytes.Equal(frame.Data, expected) {
					t.Fatal("retransmission borrowed serialization buffer")
				}
			}
		}
		if streams != 2 {
			t.Fatal("expected two retained frames", streams)
		}
		for _, packet := range packets {
			if err := server.HandleDatagram(packet, time.Unix(1000, 0)); err != nil {
				t.Fatal(err)
			}
		}
		for _, expected := range [][]byte{first, second} {
			id, err := server.AcceptStream(true)
			if err != nil {
				t.Fatal(err)
			}
			data := make([]byte, 800)
			n, err := server.ReadStream(id, data)
			if err != io.EOF || !bytes.Equal(data[:n], expected) {
				t.Fatal("protected output borrowed scratch", n, err)
			}
		}
		client.Close()
		if client.payloadScratch != nil && *client.payloadScratch != [defaultPathMTUCeiling]byte{} {
			t.Fatal("scratch retained on close")
		}
	}
}

// An endpoint lends its connections one payload scratch, as it does seal
// storage; a connection outside an endpoint makes its own when it first
// builds a packet.
func TestEndpointLendsPayloadScratch(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	if client.payloadScratch != nil {
		t.Fatal("a standalone connection made its scratch before use")
	}
	drivePair(t, client, server, false, false)
	own := client.payloadScratch
	if own == nil {
		t.Fatal("a standalone connection has no scratch after sending")
	}
	own[0] = 0xee // plaintext left by an earlier packet
	e, err := NewClientEndpoint(client, netip.MustParseAddrPort("192.0.2.1:443"))
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if client.payloadScratch != &e.payloadScratch {
		t.Fatal("the endpoint didn't lend its scratch")
	}
	if *own != [defaultPathMTUCeiling]byte{} {
		t.Fatal("the connection's own scratch was abandoned uncleared")
	}
}
