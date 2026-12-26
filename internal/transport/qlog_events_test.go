package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"net/netip"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
	"github.com/getlantern/photon/qlog"
	"github.com/getlantern/photon/qlogwriter"
)

func TestClosedEventMapping(t *testing.T) {
	app := func(remote bool) error {
		return &ApplicationError{Remote: remote, ErrorCode: 42, ErrorMessage: "bye"}
	}
	for _, tc := range []struct {
		name      string
		err       error
		initiator qlog.Initiator
		trigger   qlog.ConnectionCloseTrigger
		transport int64 // -1: none
		app       int64 // -1: none
		reason    string
	}{
		{"endpoint shutdown", ErrEndpointClosed, qlog.InitiatorLocal, qlog.ConnectionCloseTriggerAborted, -1, -1, ""},
		{"idle timeout", ErrIdleTimeout, qlog.InitiatorLocal, qlog.ConnectionCloseTriggerIdleTimeout, -1, -1, ""},
		{"handshake timeout", ErrHandshakeTimeout, qlog.InitiatorLocal, qlog.ConnectionCloseTriggerIdleTimeout, -1, -1, ""},
		{"stateless reset", ErrStatelessReset, qlog.InitiatorRemote, qlog.ConnectionCloseTriggerStatelessReset, -1, -1, ""},
		{"version negotiation", &VersionNegotiationError{}, qlog.InitiatorLocal, qlog.ConnectionCloseTriggerVersionMismatch, -1, -1, ""},
		{"local application", app(false), qlog.InitiatorLocal, "", -1, 42, "bye"},
		{"remote application", app(true), qlog.InitiatorRemote, "", -1, 42, "bye"},
		{"local transport", connectionFailure(&TransportError{Code: 0xa, Reason: "bad frame"}), qlog.InitiatorLocal, "", 0xa, -1, "bad frame"},
		{"remote transport", &ConnectionTransportError{Remote: true, ErrorCode: 0x3, ErrorMessage: "flow"}, qlog.InitiatorRemote, "", 0x3, -1, "flow"},
		{"other", errors.New("boom"), qlog.InitiatorLocal, "", 0x1, -1, "boom"},
	} {
		e := closedEvent(tc.err)
		gotTransport, gotApp := int64(-1), int64(-1)
		if e.ConnectionError != nil {
			gotTransport = int64(*e.ConnectionError)
		}
		if e.ApplicationError != nil {
			gotApp = int64(*e.ApplicationError)
		}
		if e.Initiator != tc.initiator || e.Trigger != tc.trigger || gotTransport != tc.transport || gotApp != tc.app || e.Reason != tc.reason {
			t.Errorf("%s: %+v (transport %d, application %d)", tc.name, e, gotTransport, gotApp)
		}
	}
}

type eventLog struct{ events []qlogwriter.Event }

func (l *eventLog) RecordEvent(e qlogwriter.Event) { l.events = append(l.events, e) }
func (*eventLog) Close() error                     { return nil }

// The base engine records loss and metrics from its ACKs and timers.
func TestBaseEngineQlogEvents(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	log := &eventLog{}
	client.qlog = log
	drivePair(t, client, server, false, true)
	var lost, metrics int
	for _, e := range log.events {
		switch e := e.(type) {
		case qlog.PacketLost:
			lost++
			if e.Header.PacketType != qlog.PacketTypeInitial && e.Header.PacketType != qlog.PacketTypeHandshake && e.Header.PacketType != qlog.PacketType1RTT {
				t.Fatalf("packet_lost %+v", e)
			}
		case qlog.MetricsUpdated:
			metrics++
		}
	}
	if lost == 0 || metrics == 0 {
		t.Fatalf("%d packet_lost and %d metrics_updated, want both after dropped packets", lost, metrics)
	}
}

// An ACK records the metrics it changed: the bytes it took out of flight.
func TestBaseEngineQlogMetricsFromACKs(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	drivePair(t, client, server, false, false)
	log := &eventLog{}
	client.qlog = log
	now := time.Unix(200, 0)
	if err := client.enqueue(applicationSpace, wire.PingFrame{}, 1); err != nil {
		t.Fatal(err)
	}
	b, err := client.NextDatagram(now)
	if err != nil || b == nil {
		t.Fatal("no packet", err)
	}
	inFlight := client.recovery.BytesInFlight
	if err := server.HandleDatagram(b, now); err != nil {
		t.Fatal(err)
	}
	later := now.Add(30 * time.Millisecond)
	if err := server.HandleTimeout(later); err != nil {
		t.Fatal(err)
	}
	before := len(log.events)
	for _, ack := range drain(t, server, later) {
		if err := client.HandleDatagram(ack, later); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range log.events[before:] {
		if m, ok := e.(qlog.MetricsUpdated); ok && uint64(m.BytesInFlight) < inFlight {
			return
		}
	}
	t.Fatalf("no metrics_updated from the ACK that took %d bytes out of flight", inFlight)
}

// metrics_updated is recorded only when a value changed.
func TestRecordMetricsOnlyOnChange(t *testing.T) {
	c := &Conn{qlogStarted: true}
	log := &eventLog{}
	c.qlog = log
	rtt := recovery.RTT{Latest: time.Millisecond, Minimum: time.Millisecond, Smoothed: time.Millisecond, Variation: time.Millisecond / 2, Sampled: true}
	c.recordMetrics(rtt, 12000, 0)
	c.recordMetrics(rtt, 12000, 0)
	c.recordMetrics(rtt, 12000, 1200)
	if len(log.events) != 2 {
		t.Fatalf("%d events, want 2: the repeat must be skipped", len(log.events))
	}
	if m := log.events[0].(qlog.MetricsUpdated); m.PacketsInFlight >= 0 || m.MinRTT != time.Millisecond {
		t.Fatalf("metrics %+v", m)
	}
	c.recordMetrics(recovery.RTT{Smoothed: recovery.InitialRTT, Variation: recovery.InitialRTT / 2}, 12000, 1200)
	if m := log.events[2].(qlog.MetricsUpdated); m.MinRTT != 0 || m.LatestRTT != 0 || m.SmoothedRTT != 0 || m.RTTVariance != 0 {
		t.Fatalf("an RTT reported before any sample: %+v", m)
	}
}

type logTrace struct{ log *eventLog }

func (t logTrace) AddProducer() qlogwriter.Recorder { return t.log }

// connection_started is recorded once, and a close with no start yet gets
// one first, so every trace begins with a start.
func TestRecordStartedOnceAndBeforeClose(t *testing.T) {
	c := &Conn{}
	log := &eventLog{}
	c.qlog = log
	local, remote := netip.MustParseAddrPort("127.0.0.1:1"), netip.MustParseAddrPort("127.0.0.1:2")
	c.recordStarted(local, remote)
	c.recordStarted(netip.AddrPort{}, netip.AddrPort{})
	c.recordClosed(ErrIdleTimeout)
	if len(log.events) != 2 || log.events[0].(qlog.StartedConnection).Local.IPv4 != local {
		t.Fatalf("events %+v", log.events)
	}
	unstarted := &Conn{}
	log = &eventLog{}
	unstarted.qlog = log
	unstarted.recordClosed(ErrIdleTimeout)
	if len(log.events) != 2 {
		t.Fatalf("events %+v", log.events)
	}
	if _, ok := log.events[0].(qlog.StartedConnection); !ok {
		t.Fatalf("a close without a start: %+v", log.events)
	}
}

// A lost 0-RTT packet is traced as 0-RTT, though it shares the application
// space; off multipath, no path is named.
func TestRecordLostTypes(t *testing.T) {
	c := &Conn{qlogStarted: true}
	log := &eventLog{}
	c.qlog = log
	c.recordLost(applicationSpace, []recovery.Packet{{Number: 3, EarlyData: true}, {Number: 4}}, false, 0)
	if len(log.events) != 2 {
		t.Fatalf("events %+v", log.events)
	}
	early, late := log.events[0].(qlog.PacketLost), log.events[1].(qlog.PacketLost)
	if early.Header.PacketType != qlog.PacketType0RTT || late.Header.PacketType != qlog.PacketType1RTT || early.PathID != nil || early.Trigger != "" {
		t.Fatalf("packet_lost %+v %+v", early, late)
	}
}

// Admission names the socket in connection_started even when config
// selection returns a fresh Config.
func TestAdmissionStartedKeepsLocalAcrossSelection(t *testing.T) {
	client, unused := testPair(t, wire.Version1)
	unused.Close()
	log := &eventLog{}
	template := Config{Version: wire.Version1, TLS: unused.config.TLS, Parameters: wire.DefaultTransportParameters()}
	template.Tracer = func(context.Context, []byte) qlogwriter.Trace { return logTrace{log} }
	template.qlogLocal = netip.MustParseAddrPort("192.0.2.10:443")
	template.ConfigureClient = func(config Config, _ netip.AddrPort) (Config, error) {
		return Config{Version: config.Version, TLS: config.TLS, Parameters: config.Parameters, Tracer: config.Tracer}, nil
	}
	template.VerifySourceAddress = func(netip.AddrPort) bool { return false } // no Retry
	codec, _ := token.NewRetryTokens([32]byte{9}, nil, time.Minute)
	now := time.Unix(100, 0)
	peer := netip.MustParseAddrPort("192.0.2.1:1234")
	c, response, err := AdmitInitial(context.Background(), template, codec, drain(t, client, now)[0], peer, now)
	if err != nil || c == nil {
		t.Fatal(err, len(response))
	}
	defer c.Close()
	started, ok := log.events[0].(qlog.StartedConnection)
	if !ok || started.Local.IPv4 != template.qlogLocal || started.Remote.IPv4 != peer {
		t.Fatalf("first event %+v", log.events[0])
	}
}

// DetectLoss declares time-threshold loss for packets an ACK of later ones
// left outstanding, and records it with the time_threshold trigger.
func TestDetectLossRecordsTimeThreshold(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	drivePair(t, client, server, false, false)
	log := &eventLog{}
	client.qlog = log
	now := time.Unix(200, 0)
	// Three PING-only packets: no stream data to reassemble out of order.
	var packets [][]byte
	for range 3 {
		if err := client.enqueue(applicationSpace, wire.PingFrame{}, 1); err != nil {
			t.Fatal(err)
		}
		b, err := client.NextDatagram(now)
		if err != nil || b == nil {
			t.Fatal("no PING packet", err)
		}
		packets = append(packets, append([]byte(nil), b...))
	}
	// Only the last arrives: the others stay short of the packet threshold.
	if err := server.HandleDatagram(packets[len(packets)-1], now.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	later := now.Add(30 * time.Millisecond)
	if err := server.HandleTimeout(later); err != nil {
		t.Fatal(err)
	}
	for _, ack := range drain(t, server, later) {
		if err := client.HandleDatagram(ack, later); err != nil {
			t.Fatal(err)
		}
	}
	before := len(log.events)
	if err := client.DetectLoss(later.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var lost int
	for _, e := range log.events[before:] {
		if e, ok := e.(qlog.PacketLost); ok {
			if e.Trigger != qlog.PacketLossTimeThreshold {
				t.Fatalf("packet_lost %+v", e)
			}
			lost++
		}
	}
	if lost == 0 {
		t.Fatal("DetectLoss traced no time-threshold loss")
	}
}

// On an untraced connection the recorders allocate nothing: they sit on the
// ACK and loss paths of every connection.
func TestUntracedRecordersDoNotAllocate(t *testing.T) {
	c := &Conn{}
	lost := []recovery.Packet{{Number: 1}}
	rtt := recovery.RTT{Smoothed: time.Millisecond}
	if n := testing.AllocsPerRun(100, func() {
		c.recordLost(applicationSpace, lost, false, 3)
		c.recordLost(applicationSpace, lost, true, noPath)
		c.recordMetrics(rtt, 12000, 1200)
		_ = c.metricsPath(0)
		c.recordStarted(netip.AddrPort{}, netip.AddrPort{})
	}); n != 0 {
		t.Fatalf("%v allocations per call on an untraced connection", n)
	}
}

// A real 0-RTT packet, recorded by the send path and then lost, is traced as
// 0-RTT though it shares the application packet-number space.
func TestLostEarlyDataTracedAs0RTT(t *testing.T) {
	cc, sc := testTLS(t)
	cc.ClientSessionCache = tls.NewLRUClientSessionCache(4)
	c, s := earlyPair(t, wire.Version1, cc, sc, true)
	drivePair(t, c, s, false, false)
	c, s = earlyPair(t, wire.Version1, cc, sc, true)
	log := &eventLog{}
	c.qlog = log
	if err := c.enqueue(applicationSpace, wire.PingFrame{}, 1); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	dropped := 0
	for _, b := range drain(t, c, now) {
		h, err := s.parseHeader(b)
		if err != nil {
			t.Fatal(err)
		}
		if h.Type == wire.ZeroRTT {
			dropped++
			continue
		}
		if err := s.HandleDatagram(b, now); err != nil {
			t.Fatal(err)
		}
	}
	if dropped == 0 {
		t.Fatal("no 0-RTT packet sent")
	}
	drivePair(t, c, s, false, false)
	for later := now.Add(time.Second); later.Before(now.Add(10 * time.Second)); later = later.Add(500 * time.Millisecond) {
		if err := c.HandleTimeout(later); err != nil {
			t.Fatal(err)
		}
	}
	for _, e := range log.events {
		if e, ok := e.(qlog.PacketLost); ok && e.Header.PacketType == qlog.PacketType0RTT {
			return
		}
	}
	t.Fatalf("no 0RTT packet_lost among %d events", len(log.events))
}

// A send records the bytes it put in flight, before any ACK: in both engines.
func TestSendRecordsMetrics(t *testing.T) {
	lastInFlight := func(log *eventLog) int {
		for i := len(log.events) - 1; i >= 0; i-- {
			if m, ok := log.events[i].(qlog.MetricsUpdated); ok {
				return m.BytesInFlight
			}
		}
		return -1
	}
	t.Run("base", func(t *testing.T) {
		client, server := testPair(t, wire.Version1)
		drivePair(t, client, server, false, false)
		log := &eventLog{}
		client.qlog = log
		if err := client.enqueue(applicationSpace, wire.PingFrame{}, 1); err != nil {
			t.Fatal(err)
		}
		if b, err := client.NextDatagram(time.Unix(200, 0)); err != nil || b == nil {
			t.Fatal("no packet", err)
		}
		if got := lastInFlight(log); got <= 0 {
			t.Fatalf("bytes in flight after a send: %d", got)
		}
	})
	t.Run("path", func(t *testing.T) {
		client, _ := sendingPathPair(t, wire.Version1)
		log := &eventLog{}
		client.qlog = log
		id, ok := client.survivingPath(^uint64(0))
		if !ok {
			t.Fatal("no path")
		}
		client.multipath.path(id).application.budget.Validate()
		if err := client.queueFrameOnPath(id, wire.PingFrame{}); err != nil {
			t.Fatal(err)
		}
		if b, err := client.nextPacketOnPath(id, time.Unix(101, 0)); err != nil || b == nil {
			t.Fatal("no packet", err)
		}
		if got := lastInFlight(log); got <= 0 {
			t.Fatalf("bytes in flight after a send: %d", got)
		}
	})
}

// A connection driven without a socket still has its trace begin with a
// start, with its addresses unknown, before its first metrics or loss.
func TestEventsBeforeStartGetOne(t *testing.T) {
	for name, record := range map[string]func(*Conn){
		"metrics": func(c *Conn) { c.recordMetrics(recovery.RTT{}, 1200, 0) },
		"loss":    func(c *Conn) { c.recordLost(applicationSpace, []recovery.Packet{{Number: 1}}, true, noPath) },
	} {
		c := &Conn{}
		log := &eventLog{}
		c.qlog = log
		record(c)
		if len(log.events) != 2 {
			t.Fatalf("%s: events %+v", name, log.events)
		}
		if started, ok := log.events[0].(qlog.StartedConnection); !ok || started != (qlog.StartedConnection{}) {
			t.Fatalf("%s: first event %+v, want a start with unknown addresses", name, log.events[0])
		}
	}
}

// lastMetrics returns the newest metrics_updated in log.
func lastMetrics(t *testing.T, log *eventLog) qlog.MetricsUpdated {
	t.Helper()
	for i := len(log.events) - 1; i >= 0; i-- {
		if m, ok := log.events[i].(qlog.MetricsUpdated); ok {
			return m
		}
	}
	t.Fatal("no metrics_updated")
	return qlog.MetricsUpdated{}
}

// A migration probe to the address the path sends to, provisionally or already,
// is the path's, and records what it put in flight.
func TestMigrationProbeRecordsMetrics(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	log := &eventLog{}
	c.qlog = log
	id, ok := c.survivingPath(^uint64(0))
	if !ok {
		t.Fatal("no path")
	}
	now := time.Unix(101, 0)
	tuple := pathTuple{netip.MustParseAddrPort("192.0.2.1:445"), netip.MustParseAddrPort("192.0.2.2:443")}
	candidate, err := newUncreditedMigrationCandidate(tuple, now, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	candidate.budget.Validate()
	if err := c.bindPreparedPath(id, tuple.local, tuple.remote); err != nil {
		t.Fatal(err)
	}
	data, _, err := c.sealMigrationProbe(id, candidate, now, true)
	if err != nil || len(data) == 0 {
		t.Fatal("no probe", err)
	}
	app := c.multipath.path(id).application
	if got := lastMetrics(t, log); got.BytesInFlight == 0 || uint64(got.BytesInFlight) != app.sent.BytesInFlight {
		t.Fatalf("metrics %+v, ledger has %d bytes in flight", got, app.sent.BytesInFlight)
	}
}

// After a write rejected with EMSGSIZE takes its batch back out of flight,
// the trace's metrics match the ledger again.
func TestRejectedWriteRefreshesMetrics(t *testing.T) {
	for _, owned := range []bool{false, true} {
		t.Run(map[bool]string{false: "base", true: "path"}[owned], func(t *testing.T) {
			c, _, e := batchTestPair(t, wire.Version1, owned)
			log := &eventLog{}
			c.qlog = log
			openWindow(c)
			id, err := c.OpenStream(false)
			if err != nil {
				t.Fatal(err)
			}
			writeQueued(t, c, id, make([]byte, 20*1400), false)
			now := time.Unix(101, 0)
			batch := queuedBatch(t, c, e, now)
			_, sent := batchSpace(c)
			if sent.BytesInFlight == 0 {
				t.Fatal("nothing in flight")
			}
			if !pipelineTestServer(e).settleWrite(writeCompletion{entry: batch, err: syscall.EMSGSIZE, final: true}, now) || c.closed {
				t.Fatal("rejection not settled")
			}
			if got := lastMetrics(t, log); uint64(got.BytesInFlight) != sent.BytesInFlight {
				t.Fatalf("metrics report %d bytes in flight, the ledger %d", got.BytesInFlight, sent.BytesInFlight)
			}
		})
	}
}

// Discarding the Initial and Handshake spaces takes their packets out of
// flight; the trace's metrics follow.
func TestDiscardRefreshesMetrics(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	log := &eventLog{}
	client.qlog = log
	drivePair(t, client, server, false, false)
	if got := lastMetrics(t, log); uint64(got.BytesInFlight) != client.recovery.BytesInFlight {
		t.Fatalf("trace reports %d bytes in flight after the handshake, the ledger %d", got.BytesInFlight, client.recovery.BytesInFlight)
	}
}
