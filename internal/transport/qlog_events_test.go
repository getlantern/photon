package transport

import (
	"errors"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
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

// Without loss, the base engine's metrics come from its ACKs alone.
func TestBaseEngineQlogMetricsFromACKs(t *testing.T) {
	client, server := testPair(t, wire.Version1)
	log := &eventLog{}
	client.qlog = log
	drivePair(t, client, server, false, false)
	for _, e := range log.events {
		if _, ok := e.(qlog.MetricsUpdated); ok {
			return
		}
	}
	t.Fatal("no metrics_updated from the base engine's ACKs")
}

// metrics_updated is recorded only when a value changed.
func TestRecordMetricsOnlyOnChange(t *testing.T) {
	c := &Conn{}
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
	c.recordMetrics(recovery.RTT{Smoothed: recovery.InitialRTT}, 12000, 1200)
	if m := log.events[2].(qlog.MetricsUpdated); m.MinRTT != 0 || m.LatestRTT != 0 {
		t.Fatalf("unsampled RTT reported a minimum or latest: %+v", m)
	}
}
