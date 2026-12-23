package transport

import (
	"errors"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/wire"
)

// A window doubles when gaps held up half of it while the application waited,
// however slowly the reads then come: a stream's for its own gaps, and the
// connection's for all its streams'.
func TestReceiveWindowGrowsWhenLossHoldsReadsUp(t *testing.T) {
	const window, chunk = 8192, 1024
	for _, tc := range []struct {
		name                 string
		initConn             uint64
		behind               []int // each stream's chunks behind its missing first one
		busy                 bool  // no reader was waiting
		fin                  bool  // the first stream's last chunk ends it
		closed               bool  // every gap closes before the first stream is read
		maxStream, maxConn   uint64
		deny                 bool
		wantStream, wantConn uint64 // after the first stream's gap fills
	}{
		{"half of both", window, []int{4}, false, false, false, 4 * window, 8 * window, false, 2 * window, 2 * window},
		{"less than half", window, []int{3}, false, false, false, 4 * window, 8 * window, false, window, window},
		{"half the stream's only", 2 * window, []int{4}, false, false, false, 4 * window, 8 * window, false, 2 * window, 2 * window},
		{"half the connection's only", window / 2, []int{2}, false, false, false, 4 * window, 8 * window, false, window, window},
		{"across streams", window, []int{2, 2}, false, false, false, 4 * window, 8 * window, false, window, 2 * window},
		{"across streams, all closed", window, []int{2, 2}, false, false, true, 4 * window, 8 * window, false, window, 2 * window},
		{"across finished streams, all closed", window, []int{2, 2}, false, true, true, 4 * window, 8 * window, false, window, 2 * window},
		{"across streams, less than half", window, []int{2, 1}, false, false, false, 4 * window, 8 * window, false, window, window},
		{"busy application", window, []int{4}, true, false, false, 4 * window, 8 * window, false, window, window},
		{"finished stream", window, []int{4}, false, true, false, 4 * window, 8 * window, false, window, 2 * window},
		{"capped", window, []int{4}, false, false, false, window + 100, window + 200, false, window + 100, window + 200},
		{"at their caps", window, []int{4}, false, false, false, window, window, false, window, window},
		{"connection growth denied", window, []int{4}, false, false, false, 4 * window, 8 * window, true, 2 * window, window},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := streamParameters()
			p.InitialMaxData, p.InitialMaxStreamDataBidiRemote = tc.initConn, window
			client, server := testPair(t, wire.Version1, p)
			server.config.MaxStreamReceiveWindow, server.config.MaxConnectionReceiveWindow = tc.maxStream, tc.maxConn
			drivePair(t, client, server, false, false)
			server.recovery.RTT.Sampled, server.recovery.RTT.Smoothed = true, 20*time.Millisecond
			proposed := uint64(0)
			server.SetConnectionWindowPolicy(func(n uint64) bool { proposed = n; return !tc.deny })
			push := func(id uint64, i int, fin bool) {
				t.Helper()
				if err := server.handleStreamFrame(wire.StreamFrame{StreamID: id, Offset: uint64(i * chunk), Data: make([]byte, chunk), Fin: fin}); err != nil {
					t.Fatal(err)
				}
			}
			var first uint64
			for i, behind := range tc.behind {
				id := uint64(4 * i) // client-opened, bidirectional
				if i == 0 {
					first = id
				}
				for n := range behind {
					push(id, 1+n, tc.fin && n == behind-1)
				}
				if !tc.busy {
					if _, err, _, _ := server.StreamReceive(id).ReadWait(make([]byte, 1), false); !errors.Is(err, stream.ErrWouldBlock) {
						t.Fatal(err)
					}
				}
			}
			push(first, 0, false)
			if tc.closed {
				for i := 1; i < len(tc.behind); i++ {
					push(uint64(4*i), 0, false)
				}
			}
			if n, err := server.ReadStreamAt(first, make([]byte, chunk), time.Unix(100, 0)); err != nil || n != chunk {
				t.Fatal(n, err)
			}
			if got := server.streams.objects[first].window; got != tc.wantStream {
				t.Errorf("stream window %d, want %d", got, tc.wantStream)
			}
			if got := server.streams.window; got != tc.wantConn {
				t.Errorf("connection window %d, want %d", got, tc.wantConn)
			}
			if proposed > tc.initConn {
				t.Errorf("the policy was offered %d more, over a doubling of %d", proposed, tc.initConn)
			}
		})
	}
}
