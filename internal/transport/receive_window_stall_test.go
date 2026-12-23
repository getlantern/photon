package transport

import (
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// A lost packet that holds up half the stream's window doubles it, however
// slowly the reads then come, and the connection's window keeps half as much
// again. A shorter stall, or data the application was slow to read, doesn't.
func TestReceiveWindowGrowsWhenLossHoldsReadsUp(t *testing.T) {
	const window, chunk = 8192, 1024
	for _, tc := range []struct {
		name               string
		behind             int  // chunks received behind the missing one
		unread             bool // the application hadn't read what came before
		maxStream, maxConn uint64
		deny               bool
		stream, connection uint64
	}{
		{"half the window", 3, false, 4 * window, 8 * window, false, 2 * window, 3 * window},
		{"less than half", 2, false, 4 * window, 8 * window, false, window, window},
		{"slow application", 3, true, 4 * window, 8 * window, false, window, window},
		{"capped", 3, false, window + 100, window + 200, false, window + 100, window + 200},
		{"stream at its cap", 3, false, window, 8 * window, false, window, window * 3 / 2},
		{"connection growth denied", 3, false, 4 * window, 8 * window, true, 2 * window, window},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := streamParameters()
			p.InitialMaxData, p.InitialMaxStreamDataBidiRemote = window, window
			client, server := testPair(t, wire.Version1, p)
			server.config.MaxStreamReceiveWindow, server.config.MaxConnectionReceiveWindow = tc.maxStream, tc.maxConn
			drivePair(t, client, server, false, false)
			server.recovery.RTT.Sampled, server.recovery.RTT.Smoothed = true, 20*time.Millisecond
			if tc.deny {
				server.SetConnectionWindowPolicy(func(uint64) bool { return false })
			}
			id, err := client.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.WriteStream(id, make([]byte, chunk), false); err != nil {
				t.Fatal(err)
			}
			drivePair(t, client, server, false, false)
			now := time.Unix(100, 0)
			read := func(n int) {
				t.Helper()
				if got, err := server.ReadStreamAt(id, make([]byte, n), now); err != nil || got != n {
					t.Fatal(got, err)
				}
				now = now.Add(time.Second) // far too slow for the consumption sample
			}
			push := func(i int) {
				t.Helper()
				if err := server.handleStreamFrame(wire.StreamFrame{StreamID: id, Offset: uint64(i * chunk), Data: make([]byte, chunk)}); err != nil {
					t.Fatal(err)
				}
			}
			if !tc.unread {
				read(chunk)
			}
			for i := range tc.behind {
				push(2 + i)
			}
			push(1)
			if tc.unread {
				read(chunk)
			}
			read(chunk)
			if got := server.streams.objects[id].window; got != tc.stream {
				t.Errorf("stream window %d, want %d", got, tc.stream)
			}
			if got := server.streams.window; got != tc.connection {
				t.Errorf("connection window %d, want %d", got, tc.connection)
			}
		})
	}
}
