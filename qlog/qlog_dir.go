// Package qlog provides photon's qlog tracers. DefaultConnectionTracer, set as
// quic.Config.Tracer, writes one trace per connection to the directory named
// by the QLOGDIR environment variable.
package qlog

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/getlantern/photon/internal/connid"
	"github.com/getlantern/photon/qlogwriter"
)

// EventSchema is the qlog event schema for QUIC
// (draft-ietf-quic-qlog-quic-events-14).
const EventSchema = "urn:ietf:params:qlog:events:quic-14"

func init() {
	qlogwriter.RegisterEventSchema(EventSchema)
}

// ConnectionID is the quic package's ConnectionID.
type ConnectionID = connid.ConnectionID

// DefaultConnectionTracer writes a connection's trace to
// $QLOGDIR/<odcid>_<client|server>.sqlog, creating the directory if needed.
// It returns nil, tracing nothing, when QLOGDIR is unset or the file can't
// be created; it logs the latter.
func DefaultConnectionTracer(_ context.Context, isClient bool, connID ConnectionID) qlogwriter.Trace {
	dir := os.Getenv("QLOGDIR")
	if dir == "" {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Printf("qlog: creating %s: %v", dir, err)
		return nil
	}
	vantage := "server"
	if isClient {
		vantage = "client"
	}
	path := filepath.Join(dir, fmt.Sprintf("%s_%s.sqlog", connID, vantage))
	f, err := os.Create(path)
	if err != nil {
		log.Printf("qlog: creating %s: %v", path, err)
		return nil
	}
	trace := qlogwriter.NewConnectionFileSeq(&bufferedFile{Writer: bufio.NewWriter(f), f: f}, isClient, connID)
	go trace.Run()
	return trace
}

// bufferedFile flushes its buffer before closing the file.
type bufferedFile struct {
	*bufio.Writer
	f *os.File
}

func (b *bufferedFile) Close() error {
	flushErr := b.Flush()
	closeErr := b.f.Close()
	if flushErr != nil {
		return flushErr
	}
	return closeErr
}
