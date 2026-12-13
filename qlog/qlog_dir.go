// Package qlog provides photon's qlog tracers. DefaultConnectionTracer, set as
// quic.Config.Tracer, writes one trace per connection to the directory named
// by the QLOGDIR environment variable.
package qlog

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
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
// A server's original destination CID comes from the peer, so a name already
// taken gets a numeric suffix (<odcid>_server.1.sqlog, ...) rather than
// overwriting another trace. It returns nil, tracing nothing, when QLOGDIR is
// unset or no file can be created; it logs the latter.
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
	f, err := createUnique(dir, fmt.Sprintf("%s_%s", connID, vantage))
	if err != nil {
		log.Printf("qlog: %v", err)
		return nil
	}
	trace := qlogwriter.NewConnectionFileSeq(&bufferedFile{Writer: bufio.NewWriter(f), f: f}, isClient, connID)
	go trace.Run()
	return trace
}

// maxSuffix bounds the names createUnique tries for one connection ID.
const maxSuffix = 1000

// createUnique creates dir/base.sqlog, or dir/base.N.sqlog for the first N
// not taken, never truncating an existing file.
func createUnique(dir, base string) (*os.File, error) {
	for n := 0; n < maxSuffix; n++ {
		name := base + ".sqlog"
		if n > 0 {
			name = fmt.Sprintf("%s.%d.sqlog", base, n)
		}
		path := filepath.Join(dir, name)
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("creating %s: %w", path, err)
		}
	}
	return nil, fmt.Errorf("creating %s.sqlog in %s: %d names taken", base, dir, maxSuffix)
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
