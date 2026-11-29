package interop

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	quic "github.com/getlantern/photon"
	upstream "github.com/quic-go/quic-go"
)

// The scoreboard compares photon with quic-go like for like: each scenario
// runs photon talking to photon and quic-go talking to quic-go over loopback,
// both ends in this process, so CPU, allocation and memory figures cover a
// client and a server of the same implementation. Run with
//
//	go test -run xxx -bench 'Score.*/photon$' -count=3 .
//	go test -run xxx -bench 'Score.*/quic-go$' -count=3 .
//
// (one process per implementation, so neither inherits the other's closing
// connections) and compare each metric between the rows. CPU is the process's
// user plus system time from getrusage, so nothing else should run alongside
// it. Heap per connection is live heap after two collections.

// scoreStream is the part of a stream the scoreboard uses.
type scoreStream interface {
	io.ReadWriter
	Close() error
}

// scoreConn is the part of a connection the scoreboard uses.
type scoreConn interface {
	OpenStream(context.Context) (scoreStream, error)
	AcceptStream(context.Context) (scoreStream, error)
	Close() error
}

type scoreImpl struct {
	name   string
	listen func(tb testing.TB, tlsConf *tls.Config, bulk bool) (addr string, accept func(context.Context) (scoreConn, error), stop func())
	dial   func(ctx context.Context, addr string, tlsConf *tls.Config, bulk bool) (scoreConn, error)
}

// Bulk transfers get windows large enough that flow control never limits a
// loopback transfer; the rest use each implementation's defaults.
const scoreStreamWindow, scoreConnWindow = 16 << 20, 32 << 20

func photonConfig(bulk bool) *quic.Config {
	c := &quic.Config{MaxIncomingStreams: 1 << 16}
	if bulk {
		c.InitialStreamReceiveWindow, c.MaxStreamReceiveWindow = scoreStreamWindow, scoreStreamWindow
		c.InitialConnectionReceiveWindow, c.MaxConnectionReceiveWindow = scoreConnWindow, scoreConnWindow
	}
	return c
}

func upstreamConfig(bulk bool) *upstream.Config {
	c := &upstream.Config{MaxIncomingStreams: 1 << 16}
	if bulk {
		c.InitialStreamReceiveWindow, c.MaxStreamReceiveWindow = scoreStreamWindow, scoreStreamWindow
		c.InitialConnectionReceiveWindow, c.MaxConnectionReceiveWindow = scoreConnWindow, scoreConnWindow
	}
	return c
}

type photonScoreConn struct{ c *quic.Conn }

func (p photonScoreConn) OpenStream(ctx context.Context) (scoreStream, error) {
	return p.c.OpenStreamSync(ctx)
}
func (p photonScoreConn) AcceptStream(ctx context.Context) (scoreStream, error) {
	return p.c.AcceptStream(ctx)
}
func (p photonScoreConn) Close() error { return p.c.CloseWithError(0, "") }

type upstreamScoreConn struct{ c *upstream.Conn }

func (u upstreamScoreConn) OpenStream(ctx context.Context) (scoreStream, error) {
	return u.c.OpenStreamSync(ctx)
}
func (u upstreamScoreConn) AcceptStream(ctx context.Context) (scoreStream, error) {
	return u.c.AcceptStream(ctx)
}
func (u upstreamScoreConn) Close() error { return u.c.CloseWithError(0, "") }

var scoreImpls = []scoreImpl{
	{
		name: "photon",
		listen: func(tb testing.TB, tlsConf *tls.Config, bulk bool) (string, func(context.Context) (scoreConn, error), func()) {
			l, err := quic.ListenAddr("127.0.0.1:0", tlsConf, photonConfig(bulk))
			if err != nil {
				tb.Fatal(err)
			}
			return l.Addr().String(), func(ctx context.Context) (scoreConn, error) {
				c, err := l.Accept(ctx)
				if err != nil {
					return nil, err
				}
				return photonScoreConn{c}, nil
			}, func() { l.Close() }
		},
		dial: func(ctx context.Context, addr string, tlsConf *tls.Config, bulk bool) (scoreConn, error) {
			c, err := quic.DialAddr(ctx, addr, tlsConf, photonConfig(bulk))
			if err != nil {
				return nil, err
			}
			return photonScoreConn{c}, nil
		},
	},
	{
		name: "quic-go",
		listen: func(tb testing.TB, tlsConf *tls.Config, bulk bool) (string, func(context.Context) (scoreConn, error), func()) {
			l, err := upstream.ListenAddr("127.0.0.1:0", tlsConf, upstreamConfig(bulk))
			if err != nil {
				tb.Fatal(err)
			}
			return l.Addr().String(), func(ctx context.Context) (scoreConn, error) {
				c, err := l.Accept(ctx)
				if err != nil {
					return nil, err
				}
				return upstreamScoreConn{c}, nil
			}, func() { l.Close() }
		},
		dial: func(ctx context.Context, addr string, tlsConf *tls.Config, bulk bool) (scoreConn, error) {
			c, err := upstream.DialAddr(ctx, addr, tlsConf, upstreamConfig(bulk))
			if err != nil {
				return nil, err
			}
			return upstreamScoreConn{c}, nil
		},
	},
}

// scoreMeter measures process CPU time, allocations and wall time over a span.
type scoreMeter struct {
	cpu    time.Duration
	allocs uint64
	bytes  uint64
	wall   time.Time
}

func processCPU() time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func startScoreMeter() scoreMeter {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return scoreMeter{cpu: processCPU(), allocs: m.Mallocs, bytes: m.TotalAlloc, wall: time.Now()}
}

// stop returns the CPU time, allocation count, allocated bytes and wall time
// since start.
func (s scoreMeter) stop() (cpu time.Duration, allocs, bytes uint64, wall time.Duration) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return processCPU() - s.cpu, m.Mallocs - s.allocs, m.TotalAlloc - s.bytes, time.Since(s.wall)
}

// serveDownloads answers every stream on every accepted connection by reading
// its 8-byte length request and writing that many bytes, then closing.
func serveDownloads(ctx context.Context, accept func(context.Context) (scoreConn, error)) {
	payload := make([]byte, 64<<10)
	for {
		c, err := accept(ctx)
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
					var req [8]byte
					if _, err := io.ReadFull(s, req[:]); err != nil {
						return
					}
					n := uint64(0)
					for _, b := range req {
						n = n<<8 | uint64(b)
					}
					for n > 0 {
						chunk := payload[:min(uint64(len(payload)), n)]
						if _, err := s.Write(chunk); err != nil {
							return
						}
						n -= uint64(len(chunk))
					}
					s.Close()
				}()
			}
		}()
	}
}

// download asks for n bytes on a new stream and reads them all.
func download(ctx context.Context, c scoreConn, n uint64, buf []byte) error {
	s, err := c.OpenStream(ctx)
	if err != nil {
		return err
	}
	var req [8]byte
	for i := range req {
		req[i] = byte(n >> (56 - 8*i))
	}
	if _, err := s.Write(req[:]); err != nil {
		return err
	}
	got := uint64(0)
	for {
		m, err := s.Read(buf)
		got += uint64(m)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	if got != n {
		return fmt.Errorf("received %d of %d bytes", got, n)
	}
	return s.Close()
}

func scoreServer(b *testing.B, impl scoreImpl, bulk bool) (context.Context, string, *tls.Config) {
	clientTLS, serverTLS := tlsConfigs(b)
	ctx, cancel := context.WithCancel(context.Background())
	addr, accept, stop := impl.listen(b, serverTLS, bulk)
	go serveDownloads(ctx, accept)
	b.Cleanup(func() { cancel(); stop() })
	return ctx, addr, clientTLS
}

// BenchmarkScoreBulk downloads 64 MiB over one connection.
func BenchmarkScoreBulk(b *testing.B) {
	const size = 64 << 20
	for _, impl := range scoreImpls {
		b.Run(impl.name, func(b *testing.B) {
			ctx, addr, clientTLS := scoreServer(b, impl, true)
			c, err := impl.dial(ctx, addr, clientTLS, true)
			if err != nil {
				b.Fatal(err)
			}
			defer c.Close()
			buf := make([]byte, 64<<10)
			if err := download(ctx, c, 1<<20, buf); err != nil { // warm up
				b.Fatal(err)
			}
			b.SetBytes(size)
			b.ResetTimer()
			m := startScoreMeter()
			for range b.N {
				if err := download(ctx, c, size, buf); err != nil {
					b.Fatal(err)
				}
			}
			cpu, _, bytes, wall := m.stop()
			total := float64(size) * float64(b.N)
			b.ReportMetric(total/wall.Seconds()/1e6, "MB/s")
			b.ReportMetric(float64(cpu.Nanoseconds())/total, "cpu-ns/B")
			b.ReportMetric(float64(bytes)/total, "alloc-B/B")
		})
	}
}

// BenchmarkScoreHandshake opens a connection, exchanges one byte on a stream
// and closes it, b.N times in sequence.
func BenchmarkScoreHandshake(b *testing.B) {
	for _, impl := range scoreImpls {
		b.Run(impl.name, func(b *testing.B) {
			ctx, addr, clientTLS := scoreServer(b, impl, false)
			buf := make([]byte, 16)
			failed := 0
			times := make([]time.Duration, 0, b.N)
			b.ResetTimer()
			m := startScoreMeter()
			for range b.N {
				// A dial can time out when loopback drops a packet under a
				// sustained dial rate; count it rather than end the run.
				start := time.Now()
				c, err := impl.dial(ctx, addr, clientTLS, false)
				if err != nil {
					failed++
					continue
				}
				if err := download(ctx, c, 1, buf); err != nil {
					failed++
				}
				times = append(times, time.Since(start))
				c.Close()
			}
			cpu, allocs, bytes, _ := m.stop()
			n := float64(b.N)
			if failed > b.N/100 {
				b.Fatalf("%d of %d handshakes failed", failed, b.N)
			}
			// The median, so one timed-out dial can't skew the rate.
			slices.Sort(times)
			b.ReportMetric(float64(failed), "failed")
			b.ReportMetric(float64(times[len(times)/2].Microseconds()), "µs/hs-p50")
			b.ReportMetric(float64(cpu.Microseconds())/n, "cpu-µs/hs")
			b.ReportMetric(float64(allocs)/n, "allocs/hs")
			b.ReportMetric(float64(bytes)/n/1024, "alloc-KiB/hs")
		})
	}
}

// BenchmarkScoreRPC sends a 1 KiB request and reads a 1 KiB response on a new
// stream of one connection, b.N times in sequence.
func BenchmarkScoreRPC(b *testing.B) {
	for _, impl := range scoreImpls {
		b.Run(impl.name, func(b *testing.B) {
			ctx, addr, clientTLS := scoreServer(b, impl, false)
			c, err := impl.dial(ctx, addr, clientTLS, false)
			if err != nil {
				b.Fatal(err)
			}
			defer c.Close()
			buf := make([]byte, 2048)
			b.ResetTimer()
			m := startScoreMeter()
			for range b.N {
				if err := download(ctx, c, 1024, buf); err != nil {
					b.Fatal(err)
				}
			}
			cpu, allocs, bytes, wall := m.stop()
			n := float64(b.N)
			b.ReportMetric(float64(wall.Microseconds())/n, "µs/rpc")
			b.ReportMetric(float64(cpu.Microseconds())/n, "cpu-µs/rpc")
			b.ReportMetric(float64(allocs)/n, "allocs/rpc")
			b.ReportMetric(float64(bytes)/n/1024, "alloc-KiB/rpc")
		})
	}
}

// BenchmarkScoreIdleConns holds 1000 open connections, each with one
// completed exchange, and reports the heap and goroutines they cost (client
// and server ends together).
func BenchmarkScoreIdleConns(b *testing.B) {
	const n = 1000
	for _, impl := range scoreImpls {
		b.Run(impl.name, func(b *testing.B) {
			for range b.N {
				ctx, addr, clientTLS := scoreServer(b, impl, false)
				runtime.GC()
				runtime.GC()
				var before runtime.MemStats
				runtime.ReadMemStats(&before)
				goroutines := runtime.NumGoroutine()
				conns := make([]scoreConn, 0, n)
				buf := make([]byte, 16)
				retries := 0
				for range n {
					c, err := impl.dial(ctx, addr, clientTLS, false)
					if err != nil { // see BenchmarkScoreHandshake
						retries++
						if c, err = impl.dial(ctx, addr, clientTLS, false); err != nil {
							b.Fatal(err)
						}
					}
					if err := download(ctx, c, 1, buf); err != nil {
						b.Fatal(err)
					}
					conns = append(conns, c)
				}
				time.Sleep(500 * time.Millisecond) // let both ends settle
				runtime.GC()
				runtime.GC()
				var after runtime.MemStats
				runtime.ReadMemStats(&after)
				b.ReportMetric((float64(after.HeapAlloc)-float64(before.HeapAlloc))/n/1024, "heap-KiB/conn")
				b.ReportMetric(float64(runtime.NumGoroutine()-goroutines)/n, "goroutines/conn")
				b.ReportMetric(float64(retries), "dial-retries")
				for _, c := range conns {
					c.Close()
				}
			}
		})
	}
}

// BenchmarkScoreManyConns downloads 1 MiB on each of 100 connections at once.
func BenchmarkScoreManyConns(b *testing.B) {
	const conns, size = 100, 1 << 20
	for _, impl := range scoreImpls {
		b.Run(impl.name, func(b *testing.B) {
			ctx, addr, clientTLS := scoreServer(b, impl, false)
			cs := make([]scoreConn, conns)
			for i := range cs {
				c, err := impl.dial(ctx, addr, clientTLS, false)
				if err != nil {
					b.Fatal(err)
				}
				cs[i] = c
				defer c.Close()
			}
			b.ResetTimer()
			m := startScoreMeter()
			for range b.N {
				var wg sync.WaitGroup
				errs := make(chan error, conns)
				for _, c := range cs {
					wg.Add(1)
					go func() {
						defer wg.Done()
						if err := download(ctx, c, size, make([]byte, 64<<10)); err != nil {
							errs <- err
						}
					}()
				}
				wg.Wait()
				close(errs)
				for err := range errs {
					b.Fatal(err)
				}
			}
			cpu, _, bytes, wall := m.stop()
			total := float64(conns) * size * float64(b.N)
			b.ReportMetric(total/wall.Seconds()/1e6, "MB/s")
			b.ReportMetric(float64(cpu.Nanoseconds())/total, "cpu-ns/B")
			b.ReportMetric(float64(bytes)/total, "alloc-B/B")
		})
	}
}
