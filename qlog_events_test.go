package quic

import (
	"context"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getlantern/photon/qlog"
	"github.com/getlantern/photon/qlogwriter"
)

// recordingTrace keeps every event its producers record.
type recordingTrace struct {
	mu     sync.Mutex
	events []qlogwriter.Event
	closed bool
}

func (r *recordingTrace) AddProducer() qlogwriter.Recorder { return r }
func (r *recordingTrace) RecordEvent(e qlogwriter.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}
func (r *recordingTrace) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	return nil
}

func (r *recordingTrace) snapshot() ([]qlogwriter.Event, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]qlogwriter.Event(nil), r.events...), r.closed
}

func recordingTracer(trace *recordingTrace) func(context.Context, bool, ConnectionID) qlogwriter.Trace {
	return func(context.Context, bool, ConnectionID) qlogwriter.Trace { return trace }
}

// exchange writes payload on a client stream and reads the echo back.
func exchange(t *testing.T, ctx context.Context, client, server *Conn, payload []byte) {
	t.Helper()
	go func() {
		s, err := server.AcceptStream(ctx)
		if err != nil {
			return
		}
		io.Copy(s, s)
		s.Close()
	}()
	s, err := client.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Read the echo while writing: writing it all first would deadlock once
	// the echo fills this side's receive window.
	read := make(chan error, 1)
	var got int64
	go func() {
		n, err := io.Copy(io.Discard, s)
		got = n
		read <- err
	}()
	if _, err := s.Write(payload); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if err := <-read; err != nil || got != int64(len(payload)) {
		t.Fatalf("echo: %d bytes, %v", got, err)
	}
}

func TestQlogConnectionEvents(t *testing.T) {
	clientTrace, serverTrace := &recordingTrace{}, &recordingTrace{}
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{Tracer: recordingTracer(serverTrace)})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// A concrete client address: the server sees one, and without packet
	// info a wildcard socket can't name it.
	client, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{Tracer: recordingTracer(clientTrace), LocalAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.server.Close()
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exchange(t, ctx, client, server, make([]byte, 1<<20))
	if err := client.CloseWithError(42, "bye"); err != nil {
		t.Fatal(err)
	}
	serverAddr := l.Addr().(*net.UDPAddr).AddrPort()
	for name, tc := range map[string]struct {
		trace     *recordingTrace
		remote    func(qlog.StartedConnection) bool
		initiator qlog.Initiator
	}{
		"client": {clientTrace, func(e qlog.StartedConnection) bool {
			return e.Local.IPv4 == client.LocalAddr().(*net.UDPAddr).AddrPort() && e.Remote.IPv4 == serverAddr
		}, qlog.InitiatorLocal},
		"server": {serverTrace, func(e qlog.StartedConnection) bool {
			return e.Local.IPv4 == serverAddr && e.Remote.IPv4 == client.LocalAddr().(*net.UDPAddr).AddrPort()
		}, qlog.InitiatorRemote},
	} {
		eventually(t, name+" trace closing", func() bool { _, closed := tc.trace.snapshot(); return closed })
		events, _ := tc.trace.snapshot()
		started, ok := events[0].(qlog.StartedConnection)
		if !ok || !tc.remote(started) {
			t.Fatalf("%s: first event %#v, want connection_started with the connection's addresses", name, events[0])
		}
		var metrics, closes, inFlight int
		var lastMetrics qlog.MetricsUpdated
		for _, e := range events {
			switch e := e.(type) {
			case qlog.MetricsUpdated:
				if metrics > 0 && e == lastMetrics {
					t.Fatalf("%s: metrics_updated repeated unchanged: %+v", name, e)
				}
				metrics++
				lastMetrics = e
				if e.BytesInFlight > 0 {
					inFlight++ // sends report what they put in flight
				}
			case qlog.ConnectionClosed:
				closes++
				if e.Initiator != tc.initiator || e.ApplicationError == nil || *e.ApplicationError != 42 || e.Reason != "bye" {
					t.Fatalf("%s: connection_closed %+v", name, e)
				}
			}
		}
		if closes != 1 {
			t.Fatalf("%s: %d connection_closed events", name, closes)
		}
		if inFlight == 0 {
			t.Fatalf("%s: no metrics_updated with bytes in flight", name)
		}
		// A 1 MiB echo takes dozens of ACKs, each changing bytes in flight,
		// well beyond the handshake's few.
		if metrics < 8 || lastMetrics.SmoothedRTT <= 0 || lastMetrics.MinRTT <= 0 || lastMetrics.CongestionWindow <= 0 {
			t.Fatalf("%s: %d metrics_updated, last %+v", name, metrics, lastMetrics)
		}
	}
}

// droppingRelay forwards between a client and a server, dropping client
// datagrams while drop is above zero.
type droppingRelay struct {
	socket *net.UDPConn
	drop   atomic.Int32
}

func newDroppingRelay(t *testing.T, server netip.AddrPort) *droppingRelay {
	t.Helper()
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	r := &droppingRelay{socket: socket}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var client netip.AddrPort
		buffer := make([]byte, 65535)
		for {
			n, from, err := socket.ReadFromUDPAddrPort(buffer)
			if err != nil {
				return
			}
			if from == server {
				if client.IsValid() {
					socket.WriteToUDPAddrPort(buffer[:n], client)
				}
				continue
			}
			client = from
			// Long headers (the handshake) always pass, so the loss is in 1-RTT.
			if buffer[0]&0x80 == 0 && r.drop.Load() > 0 {
				r.drop.Add(-1)
				continue
			}
			socket.WriteToUDPAddrPort(buffer[:n], server)
		}
	}()
	t.Cleanup(func() { socket.Close(); <-done })
	return r
}

func TestQlogPacketLost(t *testing.T) {
	trace := &recordingTrace{}
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	relay := newDroppingRelay(t, l.Addr().(*net.UDPAddr).AddrPort())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, relay.socket.LocalAddr().String(), clientTLS, &Config{Tracer: recordingTracer(trace)})
	if err != nil {
		t.Fatal(err)
	}
	defer client.server.Close()
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	relay.drop.Store(3)
	exchange(t, ctx, client, server, make([]byte, 256<<10))
	events, _ := trace.snapshot()
	var lost int
	for _, e := range events {
		if e, ok := e.(qlog.PacketLost); ok {
			if e.Header.PacketType != qlog.PacketType1RTT {
				t.Fatalf("packet_lost %+v, want a 1-RTT packet", e)
			}
			lost++
		}
	}
	if lost == 0 {
		t.Fatal("no packet_lost events after the relay dropped client packets")
	}
}

// A dial over a shared Transport registers through AddClient; its trace too
// starts with connection_started.
func TestQlogStartedFirstOnSharedTransport(t *testing.T) {
	trace := &recordingTrace{}
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close() // borrowed: Transport.Close leaves it open
	tr := &Transport{Conn: socket}
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := tr.Dial(ctx, l.Addr(), clientTLS, &Config{Tracer: recordingTracer(trace)}); err != nil {
		t.Fatal(err)
	}
	events, _ := trace.snapshot()
	started, ok := events[0].(qlog.StartedConnection)
	if !ok || started.Remote.IPv4 != l.Addr().(*net.UDPAddr).AddrPort() || started.Local.IPv4 != socket.LocalAddr().(*net.UDPAddr).AddrPort() {
		t.Fatalf("first event %#v, want connection_started with the connection's addresses", events[0])
	}
}

// A connection its endpoint shuts down is closed as aborted, with no
// protocol error.
func TestQlogEndpointShutdownIsAborted(t *testing.T) {
	trace := &recordingTrace{}
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{Tracer: recordingTracer(trace)})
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
	l.server.Close() // the endpoint, without a graceful close
	eventually(t, "the trace closing", func() bool { _, closed := trace.snapshot(); return closed })
	events, _ := trace.snapshot()
	for _, e := range events {
		if e, ok := e.(qlog.ConnectionClosed); ok {
			if e.ConnectionError != nil || e.ApplicationError != nil || e.Trigger != qlog.ConnectionCloseTriggerAborted {
				t.Fatalf("connection_closed %+v, want aborted without an error code", e)
			}
			return
		}
	}
	t.Fatal("no connection_closed")
}

// A wildcard socket's unspecified address is recorded as an unknown local
// endpoint, on a dial's own socket and on a shared Transport's.
func TestQlogWildcardLocalIsUnknown(t *testing.T) {
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	serverAddr := l.Addr().(*net.UDPAddr).AddrPort()
	check := func(name string, trace *recordingTrace) {
		t.Helper()
		events, _ := trace.snapshot()
		started, ok := events[0].(qlog.StartedConnection)
		if !ok || started.Local != (qlog.TupleEndpointInfo{}) || started.Remote.IPv4 != serverAddr {
			t.Fatalf("%s: first event %#v, want connection_started with an unknown local and the server", name, events[0])
		}
	}
	dialled := &recordingTrace{}
	c, err := DialAddr(ctx, l.Addr().String(), clientTLS, &Config{Tracer: recordingTracer(dialled)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.server.Close()
	check("DialAddr", dialled)
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close() // borrowed: Transport.Close leaves it open
	tr := &Transport{Conn: socket}
	defer tr.Close()
	shared := &recordingTrace{}
	if _, err := tr.Dial(ctx, l.Addr(), clientTLS, &Config{Tracer: recordingTracer(shared)}); err != nil {
		t.Fatal(err)
	}
	check("Transport.Dial", shared)
}

// plainPacketConn hides the *net.UDPConn underneath: no packet info, no
// concrete local address for the endpoint.
type plainPacketConn struct{ net.PacketConn }

// A shared Transport over a plain wildcard PacketConn still starts its
// connections' traces, with the peer, before any other event.
func TestQlogStartedOnPlainPacketConn(t *testing.T) {
	trace := &recordingTrace{}
	clientTLS, serverTLS := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", serverTLS, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{})
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close() // borrowed: Transport.Close leaves it open
	tr := &Transport{Conn: plainPacketConn{socket}}
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := tr.Dial(ctx, l.Addr(), clientTLS, &Config{Tracer: recordingTracer(trace)}); err != nil {
		t.Fatal(err)
	}
	events, _ := trace.snapshot()
	started, ok := events[0].(qlog.StartedConnection)
	if !ok || started.Local != (qlog.TupleEndpointInfo{}) || started.Remote.IPv4 != l.Addr().(*net.UDPAddr).AddrPort() {
		t.Fatalf("first event %#v, want connection_started with an unknown local and the server", events[0])
	}
}
