package qlog

import (
	"bytes"
	"encoding/json"
	"net/netip"
	"reflect"
	"testing"
	"time"

	"github.com/getlantern/photon/qlogwriter"
	"github.com/getlantern/photon/qlogwriter/jsontext"
)

func encodeEvent(t *testing.T, e qlogwriter.Event) map[string]any {
	t.Helper()
	var buf bytes.Buffer
	if err := e.Encode(jsontext.NewEncoder(&buf), time.Time{}); err != nil {
		t.Fatalf("%s: %v", e.Name(), err)
	}
	var out map[string]any
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatalf("%s: %q: %v", e.Name(), buf.Bytes(), err)
	}
	return out
}

func TestEventEncodings(t *testing.T) {
	transport, application := TransportErrorCode(0xa), ApplicationErrorCode(42)
	unassigned, crypto := TransportErrorCode(0x99), TransportErrorCode(0x128)
	pathZero := uint64(0) // path 0 is still named on a multipath connection
	for _, tc := range []struct {
		event qlogwriter.Event
		name  string
		want  string
	}{
		{StartedConnection{Local: EndpointInfo(netip.MustParseAddrPort("127.0.0.1:4433")), Remote: EndpointInfo(netip.MustParseAddrPort("[::1]:443"))},
			"quic:connection_started",
			`{"local":{"address_v4":{"ip":"127.0.0.1","port":4433}},"remote":{"address_v6":{"ip":"::1","port":443}}}`},
		{StartedConnection{Local: EndpointInfo(netip.MustParseAddrPort("[::ffff:10.0.0.1]:1")), Remote: EndpointInfo(netip.AddrPort{})},
			"quic:connection_started",
			`{"local":{"address_v4":{"ip":"10.0.0.1","port":1}},"remote":{}}`},
		{ConnectionClosed{Initiator: InitiatorRemote, ConnectionError: &transport, Reason: "bad"},
			"quic:connection_closed",
			`{"initiator":"remote","connection_error":"protocol_violation","reason":"bad"}`},
		{ConnectionClosed{Initiator: InitiatorLocal, ConnectionError: &unassigned},
			"quic:connection_closed",
			`{"initiator":"local","connection_error":"unknown","error_code":153,"reason":""}`},
		{ConnectionClosed{Initiator: InitiatorLocal, ConnectionError: &crypto},
			"quic:connection_closed",
			`{"initiator":"local","connection_error":"crypto_error_0x128","reason":""}`},
		{ConnectionClosed{Initiator: InitiatorLocal, ApplicationError: &application, Reason: "bye"},
			"quic:connection_closed",
			`{"initiator":"local","application_error":"unknown","error_code":42,"reason":"bye"}`},
		{ConnectionClosed{Initiator: InitiatorLocal, Trigger: ConnectionCloseTriggerIdleTimeout},
			"quic:connection_closed",
			`{"initiator":"local","trigger":"idle_timeout"}`},
		{MetricsUpdated{MinRTT: time.Millisecond, SmoothedRTT: 2 * time.Millisecond, LatestRTT: 1500 * time.Microsecond, RTTVariance: time.Millisecond, CongestionWindow: 12000, BytesInFlight: 3000, PacketsInFlight: -1},
			"quic:recovery_metrics_updated",
			`{"min_rtt":1,"smoothed_rtt":2,"latest_rtt":1.5,"rtt_variance":1,"congestion_window":12000,"bytes_in_flight":3000}`},
		{MetricsUpdated{CongestionWindow: 1, PacketsInFlight: 4},
			"quic:recovery_metrics_updated",
			`{"congestion_window":1,"bytes_in_flight":0,"packets_in_flight":4}`},
		{PacketLost{Header: PacketHeader{PacketType: PacketType1RTT, PacketNumber: 7}, Trigger: PacketLossTimeThreshold},
			"quic:packet_lost",
			`{"header":{"packet_type":"1RTT","packet_number":7},"trigger":"time_threshold"}`},
		{PacketLost{Header: PacketHeader{PacketType: PacketType1RTT, PacketNumber: 9}, PathID: &pathZero},
			"quic:packet_lost",
			`{"header":{"packet_type":"1RTT","packet_number":9},"path_id":0}`},
		{PacketLost{Header: PacketHeader{PacketType: PacketTypeHandshake, PacketNumber: 0}, IsMTUProbePacket: true},
			"quic:packet_lost",
			`{"header":{"packet_type":"handshake","packet_number":0},"is_mtu_probe_packet":true}`},
	} {
		if tc.event.Name() != tc.name {
			t.Errorf("Name() = %s, want %s", tc.event.Name(), tc.name)
		}
		var want map[string]any
		if err := json.Unmarshal([]byte(tc.want), &want); err != nil {
			t.Fatal(err)
		}
		if got := encodeEvent(t, tc.event); !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\n got %v\nwant %v", tc.name, got, want)
		}
	}
}
