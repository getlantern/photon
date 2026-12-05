package interop

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	quic "github.com/getlantern/photon"
)

// BenchmarkMultipathAggregate downloads over one or two emulated links of
// unequal rate and delay, between two photon endpoints. MB/s is the
// download's goodput; ideal aggregation is the sum of the links' rates.
func BenchmarkMultipathAggregate(b *testing.B) {
	fast := wanLink{delay: 10 * time.Millisecond, rate: 5e6, queue: 40 * time.Millisecond}
	slow := wanLink{delay: 40 * time.Millisecond, rate: 2.5e6, queue: 40 * time.Millisecond}
	twin := wanLink{delay: 10 * time.Millisecond, rate: 2.5e6, queue: 40 * time.Millisecond}
	bad := wanLink{delay: 150 * time.Millisecond, rate: 0.5e6, queue: 100 * time.Millisecond}
	lossy := wanLink{delay: 40 * time.Millisecond, rate: 2.5e6, queue: 40 * time.Millisecond, loss: 0.01}
	cases := []struct {
		name  string
		links []wanLink
	}{
		{"fast", []wanLink{fast}},
		{"slow", []wanLink{slow}},
		{"fast+slow", []wanLink{fast, slow}},
		{"slow+fast", []wanLink{slow, fast}},
		{"twin", []wanLink{twin}},
		{"twin+twin", []wanLink{twin, twin}},
		{"fast+bad", []wanLink{fast, bad}},
		{"fast+lossy", []wanLink{fast, lossy}},
	}
	const size = 16 << 20
	for _, window := range []uint64{32 << 20, 0} {
		for _, c := range cases {
			b.Run(fmt.Sprintf("window=%dM/%s", window>>20, c.name), func(b *testing.B) {
				var total time.Duration
				for i := 0; i < b.N; i++ {
					total += multipathDownload(b, c.links, size, window)
				}
				b.ReportMetric(float64(size)*float64(b.N)/total.Seconds()/1e6, "MB/s")
			})
		}
	}
}

// multipathDownload downloads n bytes over links, the first carrying the
// handshake. A zero window keeps the default receive windows.
func multipathDownload(tb testing.TB, links []wanLink, n, window uint64) time.Duration {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	clientTLS, serverTLS := tlsConfigs(tb)
	cfg := &quic.Config{Versions: []quic.Version{quic.Version1}, EnableMultipath: true}
	if window != 0 {
		cfg.InitialStreamReceiveWindow, cfg.MaxStreamReceiveWindow = window/2, window/2
		cfg.InitialConnectionReceiveWindow, cfg.MaxConnectionReceiveWindow = window, window
	}
	l, err := quic.ListenAddr("127.0.0.1:0", serverTLS, cfg)
	if err != nil {
		tb.Fatal(err)
	}
	defer l.Close()
	go func() {
		c, err := l.Accept(ctx)
		if err != nil {
			return
		}
		s, err := c.AcceptStream(ctx)
		if err != nil {
			return
		}
		var req [8]byte
		if _, err := io.ReadFull(s, req[:]); err != nil {
			return
		}
		s.Write(make([]byte, binary.BigEndian.Uint64(req[:])))
		s.Close()
		<-ctx.Done()
	}()
	relays := make([]*wanRelay, len(links))
	for i, link := range links {
		relays[i] = newWANRelay(tb, l.Addr().String(), link, link)
		defer relays[i].close() // per download, not when the benchmark ends
	}
	dialCfg := *cfg
	dialCfg.LocalAddr = &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	peer, err := quic.DialAddr(ctx, relays[0].addr(), clientTLS, &dialCfg)
	if err != nil {
		tb.Fatal(err)
	}
	defer peer.CloseWithError(0, "")
	for i := 1; i < len(relays); i++ {
		remote, err := net.ResolveUDPAddr("udp", relays[i].addr())
		if err != nil {
			tb.Fatal(err)
		}
		if _, err := peer.OpenPath(ctx, uint64(i), &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, remote); err != nil {
			tb.Fatal(fmt.Errorf("open path %d: %w", i, err))
		}
	}
	start := time.Now()
	s, err := peer.OpenStreamSync(ctx)
	if err != nil {
		tb.Fatal(err)
	}
	var req [8]byte
	binary.BigEndian.PutUint64(req[:], n)
	if _, err := s.Write(req[:]); err != nil {
		tb.Fatal(err)
	}
	s.Close()
	// Stream reads don't watch ctx: a stalled download fails at its deadline.
	if err := s.SetReadDeadline(time.Now().Add(60 * time.Second)); err != nil {
		tb.Fatal(err)
	}
	got, err := io.Copy(io.Discard, s)
	if err != nil || uint64(got) != n {
		tb.Fatal("download", got, "of", n, err)
	}
	return time.Since(start)
}
