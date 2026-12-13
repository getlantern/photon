package qlogwriter

import (
	"bytes"
	"encoding/json"
	"errors"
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
	if got := len(s.records(t)); got != 1+producers*each {
		t.Fatalf("%d records, want %d", got, 1+producers*each)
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
