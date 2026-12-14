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
// overwriting another trace. It returns nil when QLOGDIR is unset. The trace's
// own goroutine creates the directory and file, so the tracer doesn't block
// the endpoint; if that fails, it logs the error and the trace is discarded.
// On Unix the file is owner-only (0600): a trace names peers and close
// reasons. On Windows, where mode bits don't restrict reading, the
// directory's ACL decides who can read it.
func DefaultConnectionTracer(_ context.Context, isClient bool, connID ConnectionID) qlogwriter.Trace {
	dir := os.Getenv("QLOGDIR")
	if dir == "" {
		return nil
	}
	vantage := "server"
	if isClient {
		vantage = "client"
	}
	// The tracer runs on the endpoint's owner for accepted connections, so
	// the file is created by the trace's own goroutine, at its first write.
	out := &lazyFile{dir: dir, base: fmt.Sprintf("%s_%s", connID, vantage)}
	trace := qlogwriter.NewConnectionFileSeq(out, isClient, connID)
	go trace.Run()
	return trace
}

// lazyFile creates its file on the first Write. If that fails, it logs once
// and discards the trace.
type lazyFile struct {
	dir, base string
	out       *bufferedFile
	err       error
}

func (l *lazyFile) Write(b []byte) (int, error) {
	if l.out == nil && l.err == nil {
		l.err = os.MkdirAll(l.dir, 0o755)
		var f *os.File
		if l.err == nil {
			f, l.err = createUnique(l.dir, l.base)
		}
		if l.err != nil {
			log.Printf("qlog: %v", l.err)
		} else {
			l.out = &bufferedFile{Writer: bufio.NewWriter(f), f: f}
		}
	}
	if l.err != nil {
		return len(b), nil // discarded, already logged
	}
	return l.out.Write(b)
}

func (l *lazyFile) Close() error {
	if l.out == nil {
		return nil
	}
	return l.out.Close()
}

// maxSuffix bounds the names createUnique tries for one connection ID.
const maxSuffix = 100

// createUnique creates dir/base.sqlog, or dir/base.N.sqlog for the first N
// not taken, never truncating an existing file.
func createUnique(dir, base string) (*os.File, error) {
	for n := 0; n < maxSuffix; n++ {
		name := base + ".sqlog"
		if n > 0 {
			name = fmt.Sprintf("%s.%d.sqlog", base, n)
		}
		path := filepath.Join(dir, name)
		// Owner-only: a trace names peers and their close reasons.
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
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
