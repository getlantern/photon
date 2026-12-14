package interop

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	upstream "github.com/quic-go/quic-go"

	quic "github.com/getlantern/photon"
)

// resumeServer is a photon server that answers each stream's 8-byte length
// with that many bytes, its listener keeping congestion state in cache.
func resumeServer(tb testing.TB, ctx context.Context, serverTLS *tls.Config, cache quic.CongestionStateCache) string {
	return resumeServerAt(tb, ctx, "127.0.0.1:0", serverTLS, cache)
}

func resumeServerAt(tb testing.TB, ctx context.Context, address string, serverTLS *tls.Config, cache quic.CongestionStateCache) string {
	tb.Helper()
	const window = 32 << 20
	l, _, err := listenRetry(tb, address, serverTLS, &quic.Config{Versions: []quic.Version{quic.Version1}, InitialStreamReceiveWindow: window / 2, MaxStreamReceiveWindow: window / 2, InitialConnectionReceiveWindow: window, MaxConnectionReceiveWindow: window, CongestionStateCache: cache})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept(ctx)
			if err != nil {
				return
			}
			go func() {
				for {
					s, err := c.AcceptStream(ctx)
					if err != nil {
						return
					}
					go func() {
						var n [8]byte
						if _, err := io.ReadFull(s, n[:]); err != nil {
							return
						}
						s.Write(make([]byte, binary.BigEndian.Uint64(n[:])))
						s.Close()
					}()
				}
			}()
		}
	}()
	_, port, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		tb.Fatal(err)
	}
	return net.JoinHostPort("127.0.0.1", port)
}

// resumeDownload connects to server through a fresh relay applying link,
// downloads n bytes, closes the connection and reports how long the
// download took. during, if set, runs once the download has started.
func resumeDownload(tb testing.TB, ctx context.Context, server string, clientTLS *tls.Config, link wanLink, n uint64, during func()) time.Duration {
	return resumeDownloadWith(tb, ctx, false, server, clientTLS, link, n, during)
}

// resumeDownloadWith is resumeDownload from a photon client, if photon, or
// a quic-go one.
func resumeDownloadWith(tb testing.TB, ctx context.Context, photon bool, server string, clientTLS *tls.Config, link wanLink, n uint64, during func()) time.Duration {
	tb.Helper()
	relay := newWANRelay(tb, server, link, link)
	dialCtx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	const window = 32 << 20
	var s io.ReadWriteCloser
	var start time.Time
	if photon {
		peer, err := quic.DialAddr(dialCtx, relay.addr(), clientTLS, &quic.Config{Versions: []quic.Version{quic.Version1}, InitialStreamReceiveWindow: window / 2, MaxStreamReceiveWindow: window / 2, InitialConnectionReceiveWindow: window, MaxConnectionReceiveWindow: window})
		if err != nil {
			tb.Fatal(err)
		}
		defer peer.CloseWithError(0, "")
		start = time.Now()
		stream, err := peer.OpenStreamSync(ctx)
		if err != nil {
			tb.Fatal(err)
		}
		s = stream
	} else {
		peer, err := dialUpstreamAddr(tb, dialCtx, relay.addr(), clientTLS, &upstream.Config{Versions: []upstream.Version{upstream.Version1}, InitialStreamReceiveWindow: window / 2, MaxStreamReceiveWindow: window / 2, InitialConnectionReceiveWindow: window, MaxConnectionReceiveWindow: window})
		if err != nil {
			tb.Fatal(err)
		}
		defer peer.CloseWithError(0, "")
		start = time.Now()
		stream, err := peer.OpenStreamSync(ctx)
		if err != nil {
			tb.Fatal(err)
		}
		s = stream
	}
	var req [8]byte
	binary.BigEndian.PutUint64(req[:], n)
	if _, err := s.Write(req[:]); err != nil {
		tb.Fatal(err)
	}
	s.Close()
	if during != nil {
		var first [1]byte
		if _, err := io.ReadFull(s, first[:]); err != nil {
			tb.Fatal(err)
		}
		n--
		during()
	}
	got, err := io.Copy(io.Discard, s)
	if err != nil || uint64(got) != n {
		tb.Fatal("download", got, "of", n, err)
	}
	return time.Since(start)
}

// waitForStates waits until cache holds n states: a server connection saves
// its state once it has drained after the client closes.
func waitForStates(tb testing.TB, cache *quic.MemoryCongestionStateCache, n int) {
	tb.Helper()
	if !statesWithin(cache, n, 10*time.Second) {
		tb.Fatalf("cache holds %d states, want %d", cache.Len(), n)
	}
}

// statesWithin reports whether cache comes to hold n states within d.
func statesWithin(cache *quic.MemoryCongestionStateCache, n int, d time.Duration) bool {
	for deadline := time.Now().Add(d); cache.Len() != n; {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
	return true
}

// A server connection saves its path's state at close, keyed by the
// client's address; the client's next connection takes it, so the cache
// is empty while that connection runs, and saves its own at close. It
// holds for a listener on a concrete address, which owns its connections'
// paths, and one on a wildcard address, which doesn't, and for a photon
// client, whose path the concrete listener's owner adopts, and a quic-go
// one.
func TestCarefulResumeSavesAndResumes(t *testing.T) {
	for _, tc := range []struct {
		name, listen string
		photon       bool
	}{{"concrete/quic-go", "127.0.0.1:0", false}, {"concrete/photon", "127.0.0.1:0", true}, {"wildcard/photon", "0.0.0.0:0", true}} {
		t.Run(tc.name, func(t *testing.T) { testCarefulResumeSavesAndResumes(t, tc.listen, tc.photon) })
	}
}

func testCarefulResumeSavesAndResumes(t *testing.T, listen string, photon bool) {
	clientTLS, serverTLS := tlsConfigs(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	link := wanLink{delay: 50 * time.Millisecond, rate: 20e6 / 8, queue: 100 * time.Millisecond}
	// The relay and both endpoints run in user space on this machine; one
	// short of CPU queues datagrams in socket buffers the relay doesn't
	// shape, so the path the server measures is slower than the link, or
	// its RTT longer, and the state it saves, if any, is off the link's.
	// Each attempt starts over with a fresh server and cache; a server
	// that never saves, or never measures the link, fails all of them.
	const attempts = 3
	var cache *quic.MemoryCongestionStateCache
	var server string
	for attempt := 1; ; attempt++ {
		cache = quic.NewMemoryCongestionStateCache(0, 0)
		server = resumeServerAt(t, ctx, listen, serverTLS, cache)
		resumeDownloadWith(t, ctx, photon, server, clientTLS, link, 4<<20, nil)
		statesWithin(cache, 1, 10*time.Second)
		held := cache.Len()
		s, ok := cache.Take("127.0.0.1")
		if held == 1 && ok && s.Bandwidth >= 1e6 && s.Bandwidth <= 4e6 && s.MinRTT >= 100*time.Millisecond && s.MinRTT <= 200*time.Millisecond {
			cache.Put("127.0.0.1", s)
			break
		}
		if attempt == attempts {
			t.Fatalf("attempt %d: cache held %d states, saved %+v, %v after 4 MB through a 20 Mbit/s, 100 ms relay", attempt, held, s, ok)
		}
		t.Logf("attempt %d: cache held %d states, saved %+v, %v; retrying on a fresh server", attempt, held, s, ok)
	}
	resumeDownloadWith(t, ctx, photon, server, clientTLS, link, 4<<20, func() {
		if cache.Len() != 0 {
			t.Error("the second connection didn't take the saved state")
		}
	})
	waitForStates(t, cache, 1)
}

// BenchmarkCarefulResume times a returning client's download, after one
// warming connection to the same server, with and without Careful Resume.
// Run with -benchtime=1x.
func BenchmarkCarefulResume(b *testing.B) {
	for _, tc := range []struct {
		name string
		rtt  time.Duration
		rate float64
		n    uint64
	}{{"rtt50ms-50mbit-4MiB", 50 * time.Millisecond, 50e6 / 8, 4 << 20}, {"rtt150ms-50mbit-8MiB", 150 * time.Millisecond, 50e6 / 8, 8 << 20}, {"rtt300ms-50mbit-8MiB", 300 * time.Millisecond, 50e6 / 8, 8 << 20}} {
		for _, resume := range []bool{false, true} {
			name := tc.name + "/fresh"
			if resume {
				name = tc.name + "/resumed"
			}
			b.Run(name, func(b *testing.B) {
				clientTLS, serverTLS := tlsConfigs(b)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				cache := quic.NewMemoryCongestionStateCache(0, 0)
				server := resumeServer(b, ctx, serverTLS, cache)
				link := wanLink{delay: tc.rtt / 2, rate: tc.rate, queue: tc.rtt}
				resumeDownload(b, ctx, server, clientTLS, link, 16<<20, nil)
				waitForStates(b, cache, 1)
				if !resume {
					cache.Flush()
				}
				b.SetBytes(int64(tc.n))
				b.ResetTimer()
				d := resumeDownload(b, ctx, server, clientTLS, link, tc.n, nil)
				b.StopTimer()
				b.ReportMetric(float64(tc.n)/d.Seconds()/1e6, "MB/s")
			})
		}
	}
}

// A client that keeps its address tokens gets a resume ID in them. Its
// first connection saves under its address; its second, presenting the ID,
// takes the address's state and saves under the ID; its third takes the
// ID's, leaving anything saved under the address to clients behind it that
// don't keep tokens.
func TestCarefulResumeByToken(t *testing.T) {
	clientTLS, serverTLS := tlsConfigs(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cache := quic.NewMemoryCongestionStateCache(0, 0)
	server := resumeServer(t, ctx, serverTLS, cache)
	link := wanLink{delay: 50 * time.Millisecond, rate: 20e6 / 8, queue: 100 * time.Millisecond}
	relay := newWANRelay(t, server, link, link)
	tokens := quic.NewLRUTokenStore(4, 4)
	download := func(during func()) {
		dialCtx, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		const window = 32 << 20
		peer, err := quic.DialAddr(dialCtx, relay.addr(), clientTLS, &quic.Config{Versions: []quic.Version{quic.Version1}, TokenStore: tokens, InitialStreamReceiveWindow: window / 2, MaxStreamReceiveWindow: window / 2, InitialConnectionReceiveWindow: window, MaxConnectionReceiveWindow: window})
		if err != nil {
			t.Fatal(err)
		}
		defer peer.CloseWithError(0, "")
		s, err := peer.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var req [8]byte
		binary.BigEndian.PutUint64(req[:], 4<<20)
		if _, err := s.Write(req[:]); err != nil {
			t.Fatal(err)
		}
		s.Close()
		var first [1]byte
		if _, err := io.ReadFull(s, first[:]); err != nil {
			t.Fatal(err)
		}
		if during != nil {
			during()
		}
		if got, err := io.Copy(io.Discard, s); err != nil || got != 4<<20-1 {
			t.Fatal("download", got, err)
		}
	}
	emptyDuring := func() {
		if cache.Len() != 0 {
			t.Errorf("cache holds %d states during a resumed connection, want 0", cache.Len())
		}
	}
	download(nil)
	waitForStates(t, cache, 1)
	download(emptyDuring)
	waitForStates(t, cache, 1)
	if _, ok := cache.Take("127.0.0.1"); ok {
		t.Fatal("the client's state was saved under its address, not its ID")
	}
	cache.Put("127.0.0.1", quic.CongestionState{Bandwidth: 1, MinRTT: time.Hour})
	// Its own state, under its ID, not the address's.
	download(func() {
		if cache.Len() != 1 {
			t.Errorf("cache holds %d states during the third connection, want the address's alone", cache.Len())
		}
	})
	waitForStates(t, cache, 2)
}
