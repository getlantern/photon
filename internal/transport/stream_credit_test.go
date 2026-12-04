package transport

import (
	"io"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// A released peer stream's credit waits until the peer has at most half the
// limit unused, then goes in one MAX_STREAMS frame; a STREAMS_BLOCKED frame
// counts as use, so a peer blocked by streams it never sent on gets it at once.
func TestStreamCreditAdvertisedAtHalfWindow(t *testing.T) {
	for _, version := range []wire.Version{wire.Version1, wire.Version2} {
		t.Run(vName(version), func(t *testing.T) {
			p := streamParameters()
			p.InitialMaxStreamsUni = 4
			client, server := testPair(t, version, p)
			drivePair(t, client, server, false, false)
			pn := uint64(100)
			deliver := func(frame wire.Frame) {
				t.Helper()
				if err := server.HandleDatagram(makePeerPacket(t, client, applicationSpace, pn, frame), time.Unix(101, 0)); err != nil {
					t.Fatal(err)
				}
				pn++
			}
			// exchange opens the client's next unidirectional stream, then the
			// server accepts, reads and releases it.
			next := uint64(2)
			exchange := func() {
				t.Helper()
				id := next
				next += 4
				deliver(wire.StreamFrame{StreamID: id, Data: []byte("x"), Fin: true})
				if got, err := server.AcceptStream(true); err != nil || got != id {
					t.Fatal(got, id, err)
				}
				if _, err := server.ReadStream(id, make([]byte, 2)); err != nil && err != io.EOF {
					t.Fatal(err)
				}
				if _, err := server.ReadStream(id, make([]byte, 1)); err != io.EOF {
					t.Fatalf("EOF: %v", err)
				}
				if err := server.ReleaseStream(id); err != nil {
					t.Fatal(err)
				}
			}
			check := func(step string, limit, owed uint64) {
				t.Helper()
				if got, gotOwed := server.streams.ids.ReceiveLimit(true), server.streams.creditOwed[1]; got != limit || gotOwed != owed {
					t.Fatalf("%s: limit %d owed %d, want %d and %d", step, got, gotOwed, limit, owed)
				}
				queued := false
				for _, item := range server.spaces[applicationSpace].queue {
					if f, ok := item.frame.(wire.MaxStreamsFrame); ok && f.Unidirectional && !item.acked {
						queued = f.Maximum == limit
					}
				}
				if queued != (limit > 4) {
					t.Fatalf("%s: MAX_STREAMS for %d queued %v", step, limit, queued)
				}
			}
			// One stream used of four: three unused is more than half.
			exchange()
			check("first release", 4, 1)
			// Opening a second leaves two unused, half, so the first's credit
			// goes; with it, the second's release leaves three unused again.
			exchange()
			check("second release", 5, 1)
			exchange()
			check("third release", 6, 1)
			// The peer says it is blocked at 6: it opened the streams up to
			// there without sending on them, so the owed credit goes now.
			deliver(wire.StreamsBlockedFrame{Unidirectional: true, Limit: 6})
			check("STREAMS_BLOCKED", 7, 0)
			// A later release finds the peer still at its blocked limit.
			exchange()
			check("release after STREAMS_BLOCKED", 8, 0)
		})
	}
}
