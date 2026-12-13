package quic

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
	for _, mode := range []string{"listener", "selected"} {
		t.Run(mode, func(t *testing.T) {
			clientTracer, clientTraces := fakeTracer()
			serverTracer, serverTraces := fakeTracer()
			clientTLS, serverTLS := dialTLS(t)
			serverCfg := &Config{Tracer: serverTracer}
			if mode == "selected" {
				// The listener's own Tracer must give way to the selected Config's.
				unused, unusedTraces := fakeTracer()
				serverCfg = &Config{Tracer: unused, GetConfigForClient: func(*ClientInfo) (*Config, error) { return &Config{Tracer: serverTracer}, nil }}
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
			if c.ctx.Value(key{}) != "dial" {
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

func TestTransportTracerClosedOnce(t *testing.T) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeTrace{}
	tr := &Transport{Conn: socket, Tracer: f.AddProducer()}
	_, serverTLS := dialTLS(t)
	l, err := tr.Listen(serverTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	tr.Close()
	tr.Close()
	if _, closed := f.counts(); closed != 1 {
		t.Fatalf("Transport.Tracer closed %d times", closed)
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
		if len(data) == 0 || data[0] != qlogwriter.RecordSeparator {
			t.Fatalf("%s: no record separator: %q", vantage, data)
		}
		var header map[string]any
		if err := json.Unmarshal(data[1:], &header); err != nil {
			t.Fatalf("%s: header %q: %v", vantage, data, err)
		}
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
