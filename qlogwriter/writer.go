// Package qlogwriter writes qlog traces (draft-ietf-quic-qlog-main-schema) in
// the JSON-SEQ serialization. A Trace collects events from any number of
// producers, each a Recorder; FileSeq writes one to an io.WriteCloser and
// closes it when its last producer closes.
package qlogwriter

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/getlantern/photon/qlogwriter/jsontext"
)

// Trace is a qlog trace that can have multiple event producers. Each producer
// records events independently; when the last one closes, the trace closes.
type Trace interface {
	// AddProducer creates a Recorder for this trace. It returns nil once the
	// trace has closed.
	AddProducer() Recorder
}

// Recorder records events to a qlog trace. RecordEvent is safe for concurrent
// use. Close signals that this producer is done; it must not be called
// concurrently with RecordEvent, and RecordEvent must not be called after it.
//
// A connection calls RecordEvent on the goroutine that serves every
// connection on its socket, so RecordEvent must not block, or wait for the
// connection's context: hand events off, as FileSeq does, rather than write
// them. Close is called on a goroutine of its own and may wait.
type Recorder interface {
	RecordEvent(Event)
	io.Closer
}

// Event is a qlog event. Name is the event's name as it appears in the trace;
// Encode writes its data to encoder as one JSON object, which qlog requires
// (draft-ietf-quic-qlog-main-schema section 8.2).
type Event interface {
	Name() string
	Encode(encoder *jsontext.Encoder, eventTime time.Time) error
}

// RecordSeparator starts each record in the JSON-SEQ serialization (RFC 7464).
const RecordSeparator byte = 0x1e

type event struct {
	time  time.Time
	event Event
}

// eventQueue is how many events can wait for Run before RecordEvent drops
// them.
const eventQueue = 1024

// FileSeq is a qlog trace in the JSON-SEQ serialization
// (draft-ietf-quic-qlog-main-schema section 5). Only Run writes to the
// underlying io.WriteCloser, starting with the header, so a writer may defer
// slow work such as creating its file to its first Write. Run must be running
// for events to be written. RecordEvent never blocks: a connection records
// from the goroutine that serves every connection on its socket, so with
// eventQueue events already waiting for a slow output it drops the event, and
// Run logs how many it dropped. Closing the last producer waits for Run to
// write what remains. The underlying io.WriteCloser is closed when the last
// producer closes.
type FileSeq struct {
	w             io.WriteCloser
	recordBuf     bytes.Buffer // Run only: the record being encoded
	enc           *jsontext.Encoder
	dataBuf       bytes.Buffer // Run only: an event's data, encoded first
	dataEnc       *jsontext.Encoder
	compactBuf    bytes.Buffer // Run only: that data without whitespace
	referenceTime time.Time
	header        []byte // written first by Run
	writeErr      error  // Run only, after construction

	events     chan event
	done       chan struct{} // closed when the last producer closes
	running    atomic.Bool   // set by the Run call that runs
	dropped    atomic.Int64  // events record found no room for
	runStopped chan struct{}

	mu        sync.Mutex
	producers int
	closed    atomic.Bool // set under mu
}

var _ Trace = (*FileSeq)(nil)

// NewFileSeq returns a trace for events that belong to no connection, such
// as those of a Transport. Its header names no vantage point: the qlog
// vantage point types are client, server, network and unknown.
func NewFileSeq(w io.WriteCloser) *FileSeq {
	return newFileSeq(w, "", ConnectionID{})
}

// NewConnectionFileSeq returns a trace for one connection, identified by its
// original destination connection ID.
func NewConnectionFileSeq(w io.WriteCloser, isClient bool, odcid ConnectionID) *FileSeq {
	vantage := "server"
	if isClient {
		vantage = "client"
	}
	return newFileSeq(w, vantage, odcid)
}

func newFileSeq(w io.WriteCloser, vantage string, odcid ConnectionID) *FileSeq {
	now := time.Now()
	var header bytes.Buffer
	header.WriteByte(RecordSeparator)
	writeErr := traceHeader{vantage: vantage, group: odcid, reference: now, schemas: eventSchemas()}.encode(jsontext.NewEncoder(&header))
	t := &FileSeq{
		w:             w,
		referenceTime: now,
		header:        header.Bytes(),
		writeErr:      writeErr,
		events:        make(chan event, eventQueue),
		done:          make(chan struct{}),
		runStopped:    make(chan struct{}),
	}
	t.enc = jsontext.NewEncoder(&t.recordBuf)
	t.dataEnc = jsontext.NewEncoder(&t.dataBuf)
	return t
}

// AddProducer returns a new Recorder, or nil once the trace has closed.
func (t *FileSeq) AddProducer() Recorder {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed.Load() {
		return nil
	}
	t.producers++
	return &Writer{t: t}
}

// record queues e without the trace's lock and without waiting: when the
// queue is full, it counts e as dropped.
func (t *FileSeq) record(e Event) {
	if e == nil {
		return
	}
	now := time.Now()
	if t.closed.Load() {
		return
	}
	select {
	case t.events <- event{time: now, event: e}:
	default:
		t.dropped.Add(1)
	}
}

// Run writes recorded events until the last producer closes, then writes
// any still queued and returns. Start it on its own goroutine; further calls
// return at once. If it was never started, closing the last producer starts
// it. A failed write stops output; Run logs the error when it returns.
func (t *FileSeq) Run() {
	if t.running.CompareAndSwap(false, true) {
		t.run()
	}
}

func (t *FileSeq) run() {
	defer close(t.runStopped)
	if t.writeErr == nil {
		_, t.writeErr = t.w.Write(t.header)
	}
	for {
		select {
		case e := <-t.events:
			t.write(e)
		case <-t.done:
			for {
				select {
				case e := <-t.events:
					t.write(e)
				default:
					if t.writeErr != nil {
						log.Printf("qlog: writing the trace failed: %v", t.writeErr)
					}
					if n := t.dropped.Load(); n > 0 {
						log.Printf("qlog: dropped %d events the output couldn't keep up with", n)
					}
					return
				}
			}
		}
	}
}

// write encodes e into a record and writes it whole. An event that fails to
// encode is dropped and logged, and the trace goes on; a failed write stops
// the trace.
func (t *FileSeq) write(e event) {
	if t.writeErr != nil {
		return
	}
	// The data is encoded on its own first: it must be exactly one complete
	// JSON object (qlog main schema section 8.2).
	t.dataBuf.Reset()
	err := e.event.Encode(t.dataEnc, e.time)
	// json.Valid accepts exactly one value, whatever its whitespace, so data
	// an Encode wrote with WriteValue may be formatted freely; it is compacted
	// to keep each record on one line.
	data := bytes.TrimSpace(t.dataBuf.Bytes())
	if err == nil && (t.dataEnc.StackDepth() != 0 || len(data) == 0 || data[0] != '{' || !json.Valid(data) || !utf8.Valid(data)) {
		err = fmt.Errorf("data isn't one complete JSON object")
	}
	if err == nil {
		t.compactBuf.Reset()
		err = json.Compact(&t.compactBuf, data)
		data = t.compactBuf.Bytes()
	}
	if err != nil {
		log.Printf("qlog: dropping event %s: %v", e.event.Name(), err)
		t.dataEnc = jsontext.NewEncoder(&t.dataBuf) // its state may be unusable
		return
	}
	t.recordBuf.Reset()
	t.recordBuf.WriteByte(RecordSeparator)
	enc := encoder{enc: t.enc}
	enc.token(jsontext.BeginObject)
	enc.token(jsontext.String("time"))
	enc.token(jsontext.Float(float64(e.time.Sub(t.referenceTime).Nanoseconds()) / 1e6))
	enc.token(jsontext.String("name"))
	enc.token(jsontext.String(e.event.Name()))
	enc.token(jsontext.String("data"))
	if enc.err == nil {
		enc.err = t.enc.WriteValue(data)
	}
	enc.token(jsontext.EndObject)
	if enc.err != nil {
		log.Printf("qlog: dropping event %s: %v", e.event.Name(), enc.err)
		t.enc = jsontext.NewEncoder(&t.recordBuf)
		return
	}
	_, t.writeErr = t.w.Write(t.recordBuf.Bytes())
}

// removeProducer reports the underlying writer's Close error when the last
// producer leaves, logging it too: a buffered writer may fail only then.
func (t *FileSeq) removeProducer() error {
	t.mu.Lock()
	t.producers--
	last := t.producers == 0
	if last {
		t.closed.Store(true)
	}
	t.mu.Unlock()
	if !last {
		return nil
	}
	close(t.done)
	go t.Run() // in case it was never started; otherwise a no-op
	<-t.runStopped
	err := t.w.Close()
	if err != nil {
		log.Printf("qlog: closing the trace failed: %v", err)
	}
	return err
}

// Writer is a FileSeq's Recorder.
type Writer struct {
	t      *FileSeq
	closed sync.Once
	err    error
}

// RecordEvent queues ev, stamped with the current time. A nil ev is ignored.
func (w *Writer) RecordEvent(ev Event) { w.t.record(ev) }

// Close ends this producer; closing the trace's last producer closes the
// trace and returns the underlying writer's Close error. A second Close
// returns the first's result.
func (w *Writer) Close() error {
	w.closed.Do(func() { w.err = w.t.removeProducer() })
	return w.err
}

// encoder carries the first error across a run of tokens.
type encoder struct {
	enc *jsontext.Encoder
	err error
}

func (e *encoder) token(t jsontext.Token) {
	if e.err == nil {
		e.err = e.enc.WriteToken(t)
	}
}
