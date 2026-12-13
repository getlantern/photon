package qlogwriter

import (
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/getlantern/photon/internal/connid"
	"github.com/getlantern/photon/qlogwriter/jsontext"
)

// ConnectionID is the quic package's ConnectionID.
type ConnectionID = connid.ConnectionID

// codeVersion is photon's module version, for the trace header.
var codeVersion = func() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "(devel)"
	}
	return versionFrom(info)
}()

func versionFrom(info *debug.BuildInfo) string {
	if info.Main.Path == "github.com/getlantern/photon" {
		return info.Main.Version
	}
	for _, d := range info.Deps {
		if d.Path == "github.com/getlantern/photon" {
			switch {
			case d.Replace == nil:
				return d.Version
			case d.Replace.Version == "":
				return d.Version + " (replaced by " + d.Replace.Path + ")"
			default:
				return d.Replace.Path + " " + d.Replace.Version
			}
		}
	}
	return "(devel)"
}

var (
	schemasMu sync.Mutex
	schemas   []string
)

// RegisterEventSchema adds a qlog event schema URI to every trace header
// written afterwards. Packages that produce events call it from init; the
// quic package registers the QUIC schema (qlog.EventSchema). qlog requires a
// header to declare at least one, so with none registered a header declares
// the QUIC schema. Registering a schema twice has no further effect.
func RegisterEventSchema(schema string) {
	schemasMu.Lock()
	defer schemasMu.Unlock()
	if !slices.Contains(schemas, schema) {
		schemas = append(schemas, schema)
	}
}

// quicEventSchema is the QUIC event schema (qlog.EventSchema), which photon's
// connections produce.
const quicEventSchema = "urn:ietf:params:qlog:events:quic-14"

// eventSchemas returns the registered schemas, or, with none registered, the
// QUIC schema: qlog requires a header to declare at least one.
func eventSchemas() []string {
	schemasMu.Lock()
	defer schemasMu.Unlock()
	if len(schemas) == 0 {
		return []string{quicEventSchema}
	}
	return slices.Clone(schemas)
}

type traceHeader struct {
	vantage   string
	group     ConnectionID
	reference time.Time
	schemas   []string
}

func (h traceHeader) encode(enc *jsontext.Encoder) error {
	e := encoder{enc: enc}
	e.token(jsontext.BeginObject)
	e.token(jsontext.String("file_schema"))
	e.token(jsontext.String("urn:ietf:params:qlog:file:sequential"))
	e.token(jsontext.String("serialization_format"))
	e.token(jsontext.String("application/qlog+json-seq"))
	e.token(jsontext.String("title"))
	e.token(jsontext.String("photon qlog"))
	e.token(jsontext.String("code_version"))
	e.token(jsontext.String(codeVersion))
	e.token(jsontext.String("trace"))
	e.token(jsontext.BeginObject)
	e.token(jsontext.String("event_schemas"))
	e.token(jsontext.BeginArray)
	for _, schema := range h.schemas {
		e.token(jsontext.String(schema))
	}
	e.token(jsontext.EndArray)
	if h.vantage != "" {
		e.token(jsontext.String("vantage_point"))
		e.token(jsontext.BeginObject)
		e.token(jsontext.String("type"))
		e.token(jsontext.String(h.vantage))
		e.token(jsontext.EndObject)
	}
	e.token(jsontext.String("common_fields"))
	e.token(jsontext.BeginObject)
	if h.group.Valid() {
		e.token(jsontext.String("group_id"))
		e.token(jsontext.String(h.group.String()))
	}
	e.token(jsontext.String("reference_time"))
	e.token(jsontext.BeginObject)
	e.token(jsontext.String("clock_type"))
	e.token(jsontext.String("monotonic"))
	e.token(jsontext.String("epoch"))
	e.token(jsontext.String("unknown"))
	e.token(jsontext.String("wall_clock_time"))
	e.token(jsontext.String(h.reference.Format(time.RFC3339Nano)))
	e.token(jsontext.EndObject)
	e.token(jsontext.EndObject)
	e.token(jsontext.EndObject)
	// No longer required by the qlog drafts, but qvis reads them.
	e.token(jsontext.String("qlog_format"))
	e.token(jsontext.String("JSON-SEQ"))
	e.token(jsontext.String("qlog_version"))
	e.token(jsontext.String("0.3"))
	e.token(jsontext.EndObject)
	return e.err
}
