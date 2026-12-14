package quic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getlantern/photon/qlog"
	"github.com/getlantern/photon/qlogwriter"
)

// fakeTrace records how a tracer was called and counts its producers.
type fakeTrace struct {
	isClient bool
	id       ConnectionID
	ctx      context.Context

	mu             sync.Mutex
	opened, closed int
	// liveAtClose counts producers closed while ctx hadn't ended.
	liveAtClose int
}

func (f *fakeTrace) AddProducer() qlogwriter.Recorder {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opened++
	return fakeRecorder{f}
}

func (f *fakeTrace) counts() (opened, closed int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opened, f.closed
}

type fakeRecorder struct{ f *fakeTrace }

func (fakeRecorder) RecordEvent(qlogwriter.Event) {}
func (r fakeRecorder) Close() error {
	r.f.mu.Lock()
	defer r.f.mu.Unlock()
	r.f.closed++
	if r.f.ctx != nil && r.f.ctx.Err() == nil {
		r.f.liveAtClose++
	}
	return nil
}

// fakeTracer returns a Config.Tracer and the traces it has created.
func fakeTracer() (func(context.Context, bool, ConnectionID) qlogwriter.Trace, func() []*fakeTrace) {
	var mu sync.Mutex
	var traces []*fakeTrace
	tracer := func(ctx context.Context, isClient bool, id ConnectionID) qlogwriter.Trace {
		mu.Lock()
		defer mu.Unlock()
		f := &fakeTrace{isClient: isClient, id: id, ctx: ctx}
		traces = append(traces, f)
		return f
	}
	return tracer, func() []*fakeTrace {
		mu.Lock()
		defer mu.Unlock()
		return append([]*fakeTrace(nil), traces...)
	}
}

// eventually polls cond for up to 10 seconds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestConfigTracerLifecycle(t *testing.T) {
	for _, mode := range []string{"listener", "selected", "selected-nil", "selected-only"} {
		t.Run(mode, func(t *testing.T) {
			clientTracer, clientTraces := fakeTracer()
			serverTracer, serverTraces := fakeTracer()
			clientTLS, serverTLS := dialTLS(t)
			serverCfg := &Config{Tracer: serverTracer}
			if mode != "listener" {
				// The listener's own Tracer must give way to the selected
				// Config's, including a selected Config without one.
				selected := &Config{Tracer: serverTracer}
				if mode == "selected-nil" {
					selected = &Config{}
				}
				unused, unusedTraces := fakeTracer()
				if mode == "selected-only" {
					// Only selection supplies a Tracer: its context must still
					// be the connection's.
					unused = nil
				}
				serverCfg = &Config{Tracer: unused, GetConfigForClient: func(*ClientInfo) (*Config, error) { return selected, nil }}
				defer func() {
					if n := len(unusedTraces()); n != 0 {
						t.Errorf("the listener's Tracer ran %d times despite GetConfigForClient", n)
					}
				}()
			}
			l, err := ListenAddr("127.0.0.1:0", serverTLS, serverCfg)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			type key struct{}
			client, err := DialAddr(context.WithValue(ctx, key{}, "dial"), l.Addr().String(), clientTLS, &Config{Tracer: clientTracer})
			if err != nil {
				t.Fatal(err)
			}
			defer client.server.Close()
			server, err := l.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			ct, st := clientTraces(), serverTraces()
			if mode == "selected-nil" {
				if len(st) != 0 || server.QlogTrace() != nil {
					t.Fatalf("%d server traces, QlogTrace %v, with no selected Tracer", len(st), server.QlogTrace())
				}
				return
			}
			if len(ct) != 1 || len(st) != 1 {
				t.Fatalf("%d client and %d server traces, want one each", len(ct), len(st))
			}
			c, s := ct[0], st[0]
			if !c.isClient || s.isClient {
				t.Fatal("isClient", c.isClient, s.isClient)
			}
			if !c.id.Valid() || c.id.Len() == 0 || c.id != s.id {
				t.Fatalf("client traced %v, server %v: both should name the client's original destination CID", c.id, s.id)
			}
			dialDeadline, _ := ctx.Deadline()
			if deadline, ok := c.ctx.Deadline(); c.ctx.Value(key{}) != "dial" || !ok || !deadline.Equal(dialDeadline) {
				t.Fatal("the client's tracer didn't get the dial context")
			}
			if client.QlogTrace() != qlogwriter.Trace(c) || server.QlogTrace() != qlogwriter.Trace(s) {
				t.Fatal("QlogTrace isn't the tracer's trace")
			}
			for name, f := range map[string]*fakeTrace{"client": c, "server": s} {
				if opened, closed := f.counts(); opened != 1 || closed != 0 {
					t.Fatalf("%s: %d producers opened, %d closed while open", name, opened, closed)
				}
			}
			if err := client.CloseWithError(0, ""); err != nil {
				t.Fatal(err)
			}
			for name, f := range map[string]*fakeTrace{"client": c, "server": s} {
				eventually(t, name+" producer closing", func() bool { _, closed := f.counts(); return closed == 1 })
				if opened, closed := f.counts(); opened != 1 || closed != 1 {
					t.Fatalf("%s: %d producers opened, %d closed", name, opened, closed)
				}
			}
			// The server's tracer gets the connection's context, which ends
			// with it, before the producer closes (a recorder may wait on it).
			if s.ctx.Err() == nil {
				t.Fatal("the server tracer's context outlived its connection")
			}
			s.mu.Lock()
			live := s.liveAtClose
			s.mu.Unlock()
			if live != 0 {
				t.Fatal("the server's producer closed before its context ended")
			}
		})
	}
}

func TestTracerReturningNil(t *testing.T) {
	clientTLS, serverTLS := dialTLS(t)
	none := func(context.Context, bool, ConnectionID) qlogwriter.Trace { return nil }
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{Tracer: none})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{Tracer: none})
	if err != nil {
		t.Fatal(err)
	}
	defer client.server.Close()
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if client.QlogTrace() != nil || server.QlogTrace() != nil {
		t.Fatal("QlogTrace without a trace")
	}
}

// blockingRecorder's Close waits for release.
type blockingRecorder struct {
	entered chan struct{}
	release chan struct{}
	mu      sync.Mutex
	closes  int
}

func (*blockingRecorder) RecordEvent(qlogwriter.Event) {}
func (r *blockingRecorder) Close() error {
	r.mu.Lock()
	r.closes++
	r.mu.Unlock()
	close(r.entered)
	<-r.release
	return nil
}

// Transport.Close closes Tracer once, and no Close call returns before it has.
func TestTransportTracerClosedOnce(t *testing.T) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	r := &blockingRecorder{entered: make(chan struct{}), release: make(chan struct{})}
	tr := &Transport{Conn: socket, Tracer: r}
	_, serverTLS := dialTLS(t)
	l, err := tr.Listen(serverTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	first, second := make(chan struct{}), make(chan struct{})
	go func() { tr.Close(); close(first) }()
	<-r.entered
	go func() { tr.Close(); close(second) }()
	select {
	case <-second:
		t.Fatal("a concurrent Close returned while the Tracer was still closing")
	case <-time.After(50 * time.Millisecond):
	}
	close(r.release)
	<-first
	<-second
	tr.Close()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closes != 1 {
		t.Fatalf("Transport.Tracer closed %d times", r.closes)
	}
}

// Each version-negotiation attempt is its own connection with its own trace,
// and the abandoned attempt's producer closes.
func TestTracerPerDialAttempt(t *testing.T) {
	tracer, traces := fakeTracer()
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{Versions: []Version{Version1}})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{InitialVersion: Version2, Versions: []Version{Version2, Version1}, Tracer: tracer})
	if err != nil {
		t.Fatal(err)
	}
	defer c.server.Close()
	got := traces()
	if len(got) != 2 || got[0].id == got[1].id {
		t.Fatalf("%d traces, want one per attempt with distinct CIDs", len(got))
	}
	if c.QlogTrace() != qlogwriter.Trace(got[1]) {
		t.Fatal("the connection doesn't report the final attempt's trace")
	}
	eventually(t, "the rejected attempt's producer closing", func() bool { opened, closed := got[0].counts(); return opened == 1 && closed == 1 })
	if opened, closed := got[1].counts(); opened != 1 || closed != 0 {
		t.Fatalf("live attempt: %d producers opened, %d closed", opened, closed)
	}
}

// A trace name already taken, as a peer-chosen original CID can make it, gets
// a suffix instead of being overwritten.
func TestDefaultConnectionTracerKeepsExistingFiles(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("QLOGDIR", dir)
	id := ConnectionIDFromBytes([]byte{1, 2, 3, 4})
	for range 2 {
		trace := qlog.DefaultConnectionTracer(context.Background(), false, id)
		if trace == nil {
			t.Fatal("no trace")
		}
		r := trace.AddProducer()
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"01020304_server.sqlog", "01020304_server.1.sqlog"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || len(data) == 0 || data[0] != qlogwriter.RecordSeparator {
			t.Fatalf("%s: %q %v", name, data, err)
		}
	}
}

// DefaultConnectionTracer writes complete, closed qlog files for both sides.
func TestDefaultConnectionTracerWritesFiles(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("QLOGDIR", filepath.Join(dir, "traces"))
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{Tracer: qlog.DefaultConnectionTracer})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{Tracer: qlog.DefaultConnectionTracer})
	if err != nil {
		t.Fatal(err)
	}
	defer client.server.Close()
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if client.QlogTrace() == nil || server.QlogTrace() == nil {
		t.Fatal("no trace")
	}
	if err := client.CloseWithError(0, ""); err != nil {
		t.Fatal(err)
	}
	for _, vantage := range []string{"client", "server"} {
		var path string
		eventually(t, vantage+" qlog file", func() bool {
			matches, _ := filepath.Glob(filepath.Join(dir, "traces", "*_"+vantage+".sqlog"))
			if len(matches) != 1 {
				return false
			}
			path = matches[0]
			data, _ := os.ReadFile(path)
			// Buffered output reaches the file only when the trace closes.
			return bytes.HasSuffix(data, []byte("\n"))
		})
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
			t.Fatalf("%s: trace file mode %v, want owner-only: it names peers", vantage, info.Mode().Perm())
		}
		if len(data) == 0 || data[0] != qlogwriter.RecordSeparator {
			t.Fatalf("%s: no record separator: %q", vantage, data)
		}
		var records []map[string]any
		for _, raw := range bytes.Split(data[1:], []byte{qlogwriter.RecordSeparator}) {
			var record map[string]any
			if err := json.Unmarshal(raw, &record); err != nil {
				t.Fatalf("%s: record %q: %v", vantage, raw, err)
			}
			records = append(records, record)
		}
		names := map[any]bool{}
		for _, record := range records[1:] {
			names[record["name"]] = true
		}
		if !names["quic:connection_started"] || !names["quic:connection_closed"] {
			t.Fatalf("%s: events %v, want at least connection_started and connection_closed", vantage, names)
		}
		header := records[0]
		tr := header["trace"].(map[string]any)
		if tr["vantage_point"].(map[string]any)["type"] != vantage {
			t.Fatalf("%s: vantage point %v", vantage, tr["vantage_point"])
		}
		group := tr["common_fields"].(map[string]any)["group_id"].(string)
		if !strings.HasPrefix(filepath.Base(path), group+"_") {
			t.Fatalf("%s: file %s doesn't carry the trace's group %s", vantage, path, group)
		}
		if schemas := tr["event_schemas"].([]any); len(schemas) == 0 || schemas[0] != qlog.EventSchema {
			t.Fatalf("%s: event_schemas %v", vantage, schemas)
		}
	}
}

// Closing the listener ends its connections through Close, which must end a
// connection's context before closing its producer.
func TestTracerProducerClosesAfterContextOnListenerClose(t *testing.T) {
	tracer, traces := fakeTracer()
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{Tracer: tracer})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.server.Close()
	if _, err := l.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	l.Close()
	got := traces()
	if len(got) != 1 {
		t.Fatalf("%d traces", len(got))
	}
	s := got[0]
	eventually(t, "the server producer closing", func() bool { _, closed := s.counts(); return closed == 1 })
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.liveAtClose != 0 {
		t.Fatal("the producer closed before the connection's context ended")
	}
}

// A dial that fails after its tracer ran still closes the trace: early data
// with multipath passes config preparation but not connection creation.
func TestTracerClosedOnFailedDial(t *testing.T) {
	tracer, traces := fakeTracer()
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := DialAddrEarly(ctx, l.Addr().String(), clientTLS, &Config{EnableMultipath: true, Tracer: tracer})
	if err == nil {
		c.server.Close()
		t.Fatal("early dial with multipath succeeded")
	}
	got := traces()
	if len(got) != 1 {
		t.Fatalf("%d traces, want the failed attempt's", len(got))
	}
	eventually(t, "the failed attempt's trace closing", func() bool { opened, closed := got[0].counts(); return opened == 1 && closed == 1 })
}

// DefaultConnectionTracer traces nothing, without failing the connection or
// the process, when QLOGDIR is unset or unusable. Its directory and file are
// made by the trace's goroutine, so an unusable QLOGDIR shows only there.
func TestDefaultConnectionTracerFallbacks(t *testing.T) {
	id := ConnectionIDFromBytes([]byte{9})
	t.Setenv("QLOGDIR", "")
	if qlog.DefaultConnectionTracer(context.Background(), true, id) != nil {
		t.Fatal("a trace without QLOGDIR")
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	readOnly := t.TempDir()
	if err := os.Chmod(readOnly, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(readOnly, 0o700)
	dirs := map[string]string{"under a regular file": filepath.Join(file, "sub"), "read-only": readOnly}
	if f, err := os.Create(filepath.Join(readOnly, "probe")); err == nil {
		// Running as root, which can write a read-only directory.
		f.Close()
		os.Remove(f.Name())
		delete(dirs, "read-only")
	}
	for name, dir := range dirs {
		t.Setenv("QLOGDIR", dir)
		trace := qlog.DefaultConnectionTracer(context.Background(), true, id)
		if trace == nil {
			t.Fatalf("%s: no trace", name)
		}
		r := trace.AddProducer()
		r.RecordEvent(nil)
		if err := r.Close(); err != nil {
			t.Fatalf("%s: Close: %v", name, err)
		}
	}
	if _, tested := dirs["read-only"]; !tested {
		return
	}
	if entries, _ := os.ReadDir(readOnly); len(entries) != 0 {
		t.Fatalf("files in a read-only QLOGDIR: %v", entries)
	}
}

// A connection's recorder closes on a goroutine of its own: a Close that
// blocks, as one flushing a large trace can, doesn't stall the endpoint that
// serves the listener's other connections.
func TestSlowRecorderCloseDoesNotBlockEndpoint(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	var entered atomic.Int32
	tracer := func(context.Context, bool, ConnectionID) qlogwriter.Trace {
		return slowTrace{release: release, entered: &entered}
	}
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{Tracer: tracer})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dial := func() *Conn {
		c, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.server.Close() })
		if _, err := l.Accept(ctx); err != nil {
			t.Fatal(err)
		}
		return c
	}
	first := dial()
	if err := first.CloseWithError(0, ""); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the server recorder's Close", func() bool { return entered.Load() == 1 })
	// The first connection's recorder is stuck in Close; the endpoint must
	// still admit and serve another.
	dial()
}

type slowTrace struct {
	release <-chan struct{}
	entered *atomic.Int32
}

func (s slowTrace) AddProducer() qlogwriter.Recorder { return s }
func (slowTrace) RecordEvent(qlogwriter.Event)       {}
func (s slowTrace) Close() error {
	s.entered.Add(1)
	<-s.release
	return nil
}

// Transport.Close returns its Tracer's Close error, such as a failed flush.
func TestTransportCloseReturnsTracerError(t *testing.T) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	flushFailed := errors.New("flush failed")
	tr := &Transport{Conn: socket, Tracer: failingRecorder{flushFailed}}
	_, serverTLS := dialTLS(t)
	l, err := tr.Listen(serverTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := tr.Close(); !errors.Is(err, flushFailed) {
		t.Fatalf("first Close: %v", err)
	}
	if err := tr.Close(); !errors.Is(err, flushFailed) {
		t.Fatalf("second Close: %v", err)
	}
}

type failingRecorder struct{ err error }

func (failingRecorder) RecordEvent(qlogwriter.Event) {}
func (r failingRecorder) Close() error               { return r.err }
