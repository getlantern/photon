package http3

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"testing"
	"time"

	quic "github.com/getlantern/photon"
	"github.com/getlantern/photon/qlogwriter"
)

type nopRecorder struct{}

func (nopRecorder) RecordEvent(qlogwriter.Event) {}
func (nopRecorder) Close() error                 { return nil }

type namedTrace struct{ name string }

func (*namedTrace) AddProducer() qlogwriter.Recorder { return nopRecorder{} }

// Stream and RequestStream report their QUIC connection's trace.
func TestStreamsReportQlogTrace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	serverTrace, clientTrace := &namedTrace{"server"}, &namedTrace{"client"}
	tracer := func(trace *namedTrace) func(context.Context, bool, quic.ConnectionID) qlogwriter.Trace {
		return func(context.Context, bool, quic.ConnectionID) qlogwriter.Trace { return trace }
	}
	taken := make(chan takenStream, 1)
	server := &Server{QUICConfig: &quic.Config{Allow0RTT: true, Tracer: tracer(serverTrace)}, Handler: takeOver(http.StatusOK, taken)}
	address := listenTestServer(ctx, t, server)
	client, err := Dial(ctx, "https://"+address, &tls.Config{InsecureSkipVerify: true}, &quic.Config{Tracer: tracer(clientTrace)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	stream, err := client.OpenRequestStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := stream.QlogTrace(); got != qlogwriter.Trace(clientTrace) {
		t.Fatalf("RequestStream.QlogTrace = %v, want the client connection's", got)
	}
	request, _ := http.NewRequestWithContext(ctx, "GET", "https://"+address+"/", nil)
	if err := stream.SendRequestHeader(request); err != nil {
		t.Fatal(err)
	}
	server1 := await(ctx, t, "takeover", taken)
	if server1.err != nil {
		t.Fatal(server1.err)
	}
	if got := server1.stream.QlogTrace(); got != qlogwriter.Trace(serverTrace) {
		t.Fatalf("Stream.QlogTrace = %v, want the server connection's", got)
	}
	server1.stream.Close()
	if response, err := stream.ReadResponse(); err == nil {
		io.Copy(io.Discard, response.Body)
	}
	if (&Stream{}).QlogTrace() != nil || (&RequestStream{}).QlogTrace() != nil {
		t.Fatal("a stream without a connection reports a trace")
	}
}
