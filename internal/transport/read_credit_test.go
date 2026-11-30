package transport

import (
	"math"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// Readers compare against targets the owner republishes whenever it grants
// credit: after a read that raises the stream's and the connection's limits,
// both targets follow the new limits, and a stream whose final size is known
// has none.
func TestReadTargetsFollowCredit(t *testing.T) {
	p := streamParameters()
	p.InitialMaxData = 1000
	p.InitialMaxStreamDataBidiRemote = 400
	client, server := testPair(t, wire.Version1, p)
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	for remaining := 400; remaining > 0; {
		n, err := client.WriteStream(id, make([]byte, remaining), false)
		if err != nil || n == 0 {
			t.Fatal(n, err)
		}
		remaining -= n
	}
	drivePair(t, client, server, false, false)
	s := server.streams.objects[id]
	if got, want := s.receive.Nudge(), creditNudgeAt(400, 400); got != want {
		t.Fatal("initial stream target", got, want)
	}
	if n, err := server.ReadStreamAt(id, make([]byte, 300), time.Unix(100, 0)); n != 300 || err != nil {
		t.Fatal(n, err)
	}
	if s.receive.Limit() == 400 {
		t.Fatal("test needs the read to raise the stream limit")
	}
	if got, want := s.receive.Nudge(), creditNudgeAt(s.receive.Limit(), s.window); got != want {
		t.Fatal("stream target after credit", got, want)
	}
	flow := server.streams.receive
	if got, want := flow.Nudge(), creditNudgeAt(flow.Limit(), server.streams.window); got != want {
		t.Fatal("connection target after credit", got, want)
	}
	if n, err := client.WriteStream(id, nil, true); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	drivePair(t, client, server, false, false)
	if got := s.receive.Nudge(); got != math.MaxUint64 {
		t.Fatal("a stream with a known final size kept a target", got)
	}
}
