package qlogwriter

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/connid"
	"github.com/getlantern/photon/qlogwriter/jsontext"
)

type sink struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	closed    int
	failAfter int // fail writes after this many succeed, if fail is set
	writes    int
	fail      error
	closeErr  error
}

func (s *sink) Write(b []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	if s.fail != nil && s.writes > s.failAfter {
		return 0, s.fail
	}
	return s.buf.Write(b)
}

func (s *sink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed++
	return s.closeErr
}

func (s *sink) records(t *testing.T) []map[string]any {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	raw := s.buf.Bytes()
	if len(raw) == 0 || raw[0] != RecordSeparator {
		t.Fatalf("trace doesn't start with a record separator: %q", raw)
	}
	var out []map[string]any
	for _, record := range bytes.Split(raw[1:], []byte{RecordSeparator}) {
		if !bytes.HasSuffix(record, []byte("\n")) {
			t.Fatalf("record without its newline: %q", record)
		}
		var m map[string]any
		if err := json.Unmarshal(record, &m); err != nil {
			t.Fatalf("record %q: %v", record, err)
		}
		out = append(out, m)
	}
	return out
}

type testEvent struct{ n int }

func (testEvent) Name() string { return "test:event" }
func (e testEvent) Encode(enc *jsontext.Encoder, _ time.Time) error {
	for _, tok := range []jsontext.Token{jsontext.BeginObject, jsontext.String("n"), jsontext.Int(int64(e.n)), jsontext.EndObject} {
		if err := enc.WriteToken(tok); err != nil {
			return err
		}
	}
	return nil
}

func TestConnectionFileSeq(t *testing.T) {
	RegisterEventSchema("urn:test:schema")
	RegisterEventSchema("urn:test:schema")
	var s sink
	trace := NewConnectionFileSeq(&s, true, connid.FromBytes([]byte{0xde, 0xad}))
	go trace.Run()
	r := trace.AddProducer()
	r.RecordEvent(testEvent{1})
	r.RecordEvent(testEvent{2})
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if s.closed != 1 {
		t.Fatalf("underlying writer closed %d times", s.closed)
	}
	records := s.records(t)
	if len(records) != 3 {
		t.Fatalf("%d records, want a header and 2 events", len(records))
	}
	header := records[0]
	if header["file_schema"] != "urn:ietf:params:qlog:file:sequential" || header["serialization_format"] != "application/qlog+json-seq" || header["qlog_format"] != "JSON-SEQ" {
		t.Fatalf("header %v", header)
	}
	tr := header["trace"].(map[string]any)
	if tr["vantage_point"].(map[string]any)["type"] != "client" {
		t.Fatalf("vantage point %v", tr["vantage_point"])
	}
	common := tr["common_fields"].(map[string]any)
	if common["group_id"] != "dead" {
		t.Fatalf("group_id %v", common["group_id"])
	}
	if _, err := time.Parse(time.RFC3339Nano, common["reference_time"].(map[string]any)["wall_clock_time"].(string)); err != nil {
		t.Fatal(err)
	}
	if schemas := tr["event_schemas"].([]any); len(schemas) != 1 || schemas[0] != "urn:test:schema" {
		t.Fatalf("event_schemas %v", schemas)
	}
	for i, ev := range records[1:] {
		if ev["name"] != "test:event" || ev["data"].(map[string]any)["n"] != float64(i+1) {
			t.Fatalf("event %d: %v", i, ev)
		}
		if ms, ok := ev["time"].(float64); !ok || ms < 0 {
			t.Fatalf("event %d time %v", i, ev["time"])
		}
	}
}

// Event times are milliseconds since the trace's reference time.
func TestFileSeqEventTimes(t *testing.T) {
	var s sink
	trace := NewFileSeq(&s)
	go trace.Run()
	r := trace.AddProducer()
	r.RecordEvent(testEvent{1})
	time.Sleep(30 * time.Millisecond)
	r.RecordEvent(testEvent{2})
	r.Close()
	records := s.records(t)
	first, second := records[1]["time"].(float64), records[2]["time"].(float64)
	if gap := second - first; gap < 30 || gap > 5000 {
		t.Fatalf("events %v ms apart, want about 30 (times %v, %v)", gap, first, second)
	}
}

func TestFileSeqClosesAfterLastProducer(t *testing.T) {
	var s sink
	trace := NewFileSeq(&s)
	go trace.Run()
	a, b := trace.AddProducer(), trace.AddProducer()
	a.RecordEvent(testEvent{1})
	a.Close()
	a.Close() // a second Close must not count as another producer leaving
	if s.closed != 0 {
		t.Fatal("closed while a producer remains")
	}
	b.RecordEvent(testEvent{2})
	b.Close()
	if s.closed != 1 {
		t.Fatalf("underlying writer closed %d times", s.closed)
	}
	if trace.AddProducer() != nil {
		t.Fatal("AddProducer on a closed trace")
	}
	records := s.records(t)
	if len(records) != 3 {
		t.Fatalf("records %v", records)
	}
	tr := records[0]["trace"].(map[string]any)
	// qlog's vantage point types are client, server, network and unknown.
	if _, named := tr["vantage_point"]; named {
		t.Fatalf("a transport trace names a vantage point: %v", tr["vantage_point"])
	}
	if _, grouped := tr["common_fields"].(map[string]any)["group_id"]; grouped {
		t.Fatal("a transport trace names a group")
	}
	if _, declared := tr["event_schemas"].([]any); !declared {
		t.Fatal("no event_schemas")
	}
}

func TestFileSeqConcurrentProducers(t *testing.T) {
	var s sink
	trace := NewFileSeq(&s)
	go trace.Run()
	const producers, each = 8, 200
	recorders := make([]Recorder, producers)
	for i := range recorders {
		recorders[i] = trace.AddProducer()
	}
	var wg sync.WaitGroup
	for _, r := range recorders {
		wg.Go(func() {
			for i := range each {
				r.RecordEvent(testEvent{i})
			}
			r.Close()
		})
	}
	wg.Wait()
	// Each event is written, or counted dropped when the queue was full.
	if got, dropped := len(s.records(t)), int(trace.dropped.Load()); got+dropped != 1+producers*each {
		t.Fatalf("%d records and %d dropped, want %d events in all", got, dropped, 1+producers*each)
	}
}

// After a failed write, the trace writes nothing more but still closes.
func TestFileSeqWriteErrorStopsOutput(t *testing.T) {
	// The header is one write; each event starts with its separator's write.
	s := sink{fail: errors.New("disk full"), failAfter: 2}
	trace := NewFileSeq(&s)
	done := make(chan struct{})
	go func() { trace.Run(); close(done) }()
	r := trace.AddProducer()
	for i := range 5 {
		r.RecordEvent(testEvent{i})
	}
	r.Close()
	<-done
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed != 1 {
		t.Fatalf("closed %d times", s.closed)
	}
	if s.writes != s.failAfter+1 {
		t.Fatalf("%d writes, want %d: writing went on after a failure", s.writes, s.failAfter+1)
	}
}

// The last producer's Close returns the output's Close error, which a
// buffered file's final flush can produce.
func TestFileSeqReturnsCloseError(t *testing.T) {
	flushFailed := errors.New("flush failed")
	s := sink{closeErr: flushFailed}
	trace := NewFileSeq(&s)
	go trace.Run()
	a, b := trace.AddProducer(), trace.AddProducer()
	if err := a.Close(); err != nil {
		t.Fatalf("a producer that isn't last: %v", err)
	}
	if err := b.Close(); !errors.Is(err, flushFailed) {
		t.Fatalf("last producer's Close: %v", err)
	}
	if err := b.Close(); !errors.Is(err, flushFailed) {
		t.Fatalf("second Close: %v", err)
	}
}

// With no schema registered, a header still declares one, as qlog requires:
// the QUIC schema photon's connections produce.
func TestHeaderDeclaresQUICSchemaByDefault(t *testing.T) {
	schemasMu.Lock()
	saved := schemas
	schemas = nil
	schemasMu.Unlock()
	defer func() {
		schemasMu.Lock()
		schemas = saved
		schemasMu.Unlock()
	}()
	var s sink
	trace := NewFileSeq(&s)
	go trace.Run()
	trace.AddProducer().Close()
	declared := s.records(t)[0]["trace"].(map[string]any)["event_schemas"].([]any)
	if len(declared) != 1 || declared[0] != "urn:ietf:params:qlog:events:quic-14" {
		t.Fatalf("event_schemas %v", declared)
	}
}

type halfEvent struct{}

func (halfEvent) Name() string { return "test:half" }
func (halfEvent) Encode(enc *jsontext.Encoder, _ time.Time) error {
	for _, tok := range []jsontext.Token{jsontext.BeginObject, jsontext.String("k"), jsontext.String("v")} {
		if err := enc.WriteToken(tok); err != nil {
			return err
		}
	}
	return nil // without EndObject
}

// An event that leaves its data incomplete is dropped; the records before and
// after it are intact.
func TestFileSeqDropsIncompleteEvent(t *testing.T) {
	var s sink
	trace := NewFileSeq(&s)
	go trace.Run()
	r := trace.AddProducer()
	r.RecordEvent(testEvent{1})
	r.RecordEvent(halfEvent{})
	r.RecordEvent(testEvent{2})
	r.Close()
	records := s.records(t)
	if len(records) != 3 || records[1]["data"].(map[string]any)["n"] != float64(1) || records[2]["data"].(map[string]any)["n"] != float64(2) {
		t.Fatalf("records %v", records)
	}
}

// Only Run writes, header included, so a constructor called on a connection's
// endpoint never waits on the output: a writer may create its file lazily.
func TestFileSeqWritesOnlyFromRun(t *testing.T) {
	var s sink
	trace := NewConnectionFileSeq(&s, false, connid.FromBytes([]byte{1}))
	r := trace.AddProducer()
	s.mu.Lock()
	writes := s.writes
	s.mu.Unlock()
	if writes != 0 {
		t.Fatalf("%d writes before Run", writes)
	}
	go trace.Run()
	r.Close()
	if records := s.records(t); len(records) != 1 {
		t.Fatalf("records %v", records)
	}
}

// Closing the last producer of a trace whose Run was never started starts it,
// rather than waiting forever.
func TestFileSeqCloseWithoutRun(t *testing.T) {
	var s sink
	trace := NewFileSeq(&s)
	r := trace.AddProducer()
	r.RecordEvent(testEvent{1})
	done := make(chan struct{})
	go func() { r.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for a Run that was never started")
	}
	if len(s.records(t)) != 2 {
		t.Fatal("header and event not written")
	}
	trace.Run() // returns at once
}

type stallingSink struct {
	sink
	release chan struct{}
}

func (s *stallingSink) Write(b []byte) (int, error) {
	<-s.release
	return s.sink.Write(b)
}

// RecordEvent never blocks: with the output stalled and the queue full, it
// drops events, so a connection's owner goroutine is never held up.
func TestFileSeqDropsWhenFull(t *testing.T) {
	if eventQueue != 1024 {
		t.Fatalf("eventQueue %d, want 1024 events of headroom", eventQueue)
	}
	var logged bytes.Buffer
	log.SetOutput(&logged)
	defer log.SetOutput(os.Stderr)
	s := &stallingSink{release: make(chan struct{})}
	trace := NewFileSeq(s)
	go trace.Run() // stalls writing the header
	r := trace.AddProducer()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range eventQueue + 10 {
			r.RecordEvent(testEvent{i})
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		close(s.release)
		t.Fatal("RecordEvent blocked on a full queue")
	}
	if got := trace.dropped.Load(); got != 10 {
		t.Errorf("dropped %d events, want the 10 beyond the queue", got)
	}
	close(s.release)
	r.Close()
	if got := len(s.records(t)); got != 1+eventQueue {
		t.Fatalf("%d records, want the header and the %d queued events", got, eventQueue)
	}
	if !strings.Contains(logged.String(), "dropped 10 events") {
		t.Fatalf("no drop summary logged: %q", logged.String())
	}
}

type badDataEvent struct{ tokens []jsontext.Token }

func (badDataEvent) Name() string { return "test:bad" }
func (e badDataEvent) Encode(enc *jsontext.Encoder, _ time.Time) error {
	for _, tok := range e.tokens {
		if err := enc.WriteToken(tok); err != nil {
			return err
		}
	}
	return nil
}

// An event's data must be exactly one JSON object; other data is dropped.
func TestFileSeqDropsNonObjectData(t *testing.T) {
	var s sink
	trace := NewFileSeq(&s)
	go trace.Run()
	r := trace.AddProducer()
	r.RecordEvent(badDataEvent{[]jsontext.Token{jsontext.String("x")}})
	r.RecordEvent(badDataEvent{[]jsontext.Token{jsontext.BeginArray, jsontext.EndArray}})
	r.RecordEvent(badDataEvent{[]jsontext.Token{jsontext.BeginObject, jsontext.EndObject, jsontext.BeginObject, jsontext.EndObject}})
	r.RecordEvent(testEvent{7})
	r.Close()
	records := s.records(t)
	if len(records) != 2 || records[1]["data"].(map[string]any)["n"] != float64(7) {
		t.Fatalf("records %v", records)
	}
}

func TestCodeVersion(t *testing.T) {
	photon := "github.com/getlantern/photon"
	for _, tc := range []struct {
		info *debug.BuildInfo
		want string
	}{
		{&debug.BuildInfo{Main: debug.Module{Path: photon, Version: "v1.2.3"}}, "v1.2.3"},
		{&debug.BuildInfo{Deps: []*debug.Module{{Path: photon, Version: "v0.8.0"}}}, "v0.8.0"},
		{&debug.BuildInfo{Deps: []*debug.Module{{Path: photon, Version: "v0.8.0", Replace: &debug.Module{Path: "../photon"}}}}, "v0.8.0 (replaced by ../photon)"},
		{&debug.BuildInfo{Deps: []*debug.Module{{Path: photon, Version: "v0.8.0", Replace: &debug.Module{Path: "github.com/fork/photon", Version: "v0.9.1"}}}}, "github.com/fork/photon v0.9.1"},
		{&debug.BuildInfo{}, "(devel)"},
	} {
		if got := versionFrom(tc.info); got != tc.want {
			t.Errorf("versionFrom = %q, want %q", got, tc.want)
		}
	}
}

// A second Run returns at once while the first is still running.
func TestFileSeqSecondRunReturns(t *testing.T) {
	var s sink
	trace := NewFileSeq(&s)
	r := trace.AddProducer()
	defer r.Close()
	go trace.Run()
	for !trace.running.Load() { // the first Run has won the election
		time.Sleep(time.Millisecond)
	}
	done := make(chan struct{})
	go func() { trace.Run(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("a second Run waited for the first")
	}
}

type formattedEvent struct{}

func (formattedEvent) Name() string { return "test:formatted" }
func (formattedEvent) Encode(enc *jsontext.Encoder, _ time.Time) error {
	return enc.WriteValue(jsontext.Value("\n  {\n    \"n\": 3,\n    \"s\": \"a b\"\n  }\n"))
}

// Data written with WriteValue may be formatted freely: it is kept, compacted.
func TestFileSeqAcceptsFormattedData(t *testing.T) {
	var s sink
	trace := NewFileSeq(&s)
	go trace.Run()
	r := trace.AddProducer()
	r.RecordEvent(formattedEvent{})
	r.Close()
	records := s.records(t)
	if len(records) != 2 || records[1]["data"].(map[string]any)["n"] != float64(3) {
		t.Fatalf("records %v", records)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	last := bytes.LastIndexByte(s.buf.Bytes()[:s.buf.Len()-1], RecordSeparator)
	if record := s.buf.Bytes()[last:]; bytes.Count(record, []byte("\n")) != 1 || !bytes.Contains(record, []byte(`"data":{"n":3,"s":"a b"}`)) {
		t.Fatalf("record not compacted to one line: %q", record)
	}
}
