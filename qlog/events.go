package qlog

import (
	"fmt"
	"net/netip"
	"time"

	"github.com/getlantern/photon/qlogwriter/jsontext"
)

// Initiator is the endpoint that started an action.
type Initiator string

const (
	InitiatorLocal  Initiator = "local"
	InitiatorRemote Initiator = "remote"
)

// ConnectionCloseTrigger says why a connection closed when no error code does.
type ConnectionCloseTrigger string

const (
	ConnectionCloseTriggerIdleTimeout     ConnectionCloseTrigger = "idle_timeout"
	ConnectionCloseTriggerApplication     ConnectionCloseTrigger = "application"
	ConnectionCloseTriggerVersionMismatch ConnectionCloseTrigger = "version_mismatch"
	ConnectionCloseTriggerStatelessReset  ConnectionCloseTrigger = "stateless_reset"
	ConnectionCloseTriggerAborted         ConnectionCloseTrigger = "aborted"
)

// TransportErrorCode is a QUIC transport error code (RFC 9000 section 20.1).
type TransportErrorCode uint64

// ApplicationErrorCode is an application protocol's error code.
type ApplicationErrorCode uint64

// PacketType names a QUIC packet type.
type PacketType string

const (
	PacketTypeInitial   PacketType = "initial"
	PacketTypeHandshake PacketType = "handshake"
	PacketType0RTT      PacketType = "0RTT"
	PacketType1RTT      PacketType = "1RTT"
	PacketTypeUnknown   PacketType = "unknown"
)

// PacketLossReason is the loss-detection rule that declared a packet lost.
type PacketLossReason string

const (
	PacketLossReorderingThreshold PacketLossReason = "reordering_threshold"
	PacketLossTimeThreshold       PacketLossReason = "time_threshold"
)

// TupleEndpointInfo is one end of a network tuple. At most one address is
// set; an unknown end has neither.
type TupleEndpointInfo struct {
	IPv4 netip.AddrPort
	IPv6 netip.AddrPort
}

// EndpointInfo returns the TupleEndpointInfo for address.
func EndpointInfo(address netip.AddrPort) TupleEndpointInfo {
	address = netip.AddrPortFrom(address.Addr().Unmap(), address.Port())
	switch {
	case !address.IsValid():
		return TupleEndpointInfo{}
	case address.Addr().Is4():
		return TupleEndpointInfo{IPv4: address}
	default:
		return TupleEndpointInfo{IPv6: address}
	}
}

func (p TupleEndpointInfo) encode(enc *jsontext.Encoder) error {
	h := helper{enc: enc}
	h.token(jsontext.BeginObject)
	for _, a := range []struct {
		name string
		addr netip.AddrPort
	}{{"address_v4", p.IPv4}, {"address_v6", p.IPv6}} {
		if a.addr.IsValid() {
			h.token(jsontext.String(a.name))
			h.token(jsontext.BeginObject)
			h.token(jsontext.String("ip"))
			h.token(jsontext.String(a.addr.Addr().String()))
			h.token(jsontext.String("port"))
			h.token(jsontext.Uint(uint64(a.addr.Port())))
			h.token(jsontext.EndObject)
		}
	}
	h.token(jsontext.EndObject)
	return h.err
}

// Event names follow draft-ietf-quic-qlog-quic-events-14, the schema traces
// declare (EventSchema): every event is in the quic namespace. quic-go v0.65
// declares the same schema but uses the older transport: and recovery:
// names.

// StartedConnection is quic:connection_started.
type StartedConnection struct {
	Local  TupleEndpointInfo
	Remote TupleEndpointInfo
}

func (StartedConnection) Name() string { return "quic:connection_started" }

func (e StartedConnection) Encode(enc *jsontext.Encoder, _ time.Time) error {
	h := helper{enc: enc}
	h.token(jsontext.BeginObject)
	h.token(jsontext.String("local"))
	h.do(func() error { return e.Local.encode(enc) })
	h.token(jsontext.String("remote"))
	h.do(func() error { return e.Remote.encode(enc) })
	h.token(jsontext.EndObject)
	return h.err
}

// ConnectionClosed is quic:connection_closed. At most one of
// ConnectionError and ApplicationError is set; Reason accompanies either.
type ConnectionClosed struct {
	Initiator        Initiator
	ConnectionError  *TransportErrorCode
	ApplicationError *ApplicationErrorCode
	Reason           string
	Trigger          ConnectionCloseTrigger
}

func (ConnectionClosed) Name() string { return "quic:connection_closed" }

func (e ConnectionClosed) Encode(enc *jsontext.Encoder, _ time.Time) error {
	h := helper{enc: enc}
	h.token(jsontext.BeginObject)
	h.token(jsontext.String("initiator"))
	h.token(jsontext.String(string(e.Initiator)))
	if e.ConnectionError != nil {
		h.token(jsontext.String("connection_error"))
		if name := e.ConnectionError.String(); name != "" {
			h.token(jsontext.String(name))
		} else {
			h.token(jsontext.String("unknown"))
			h.token(jsontext.String("error_code"))
			h.token(jsontext.Uint(uint64(*e.ConnectionError)))
		}
	}
	if e.ApplicationError != nil {
		h.token(jsontext.String("application_error"))
		h.token(jsontext.String("unknown"))
		h.token(jsontext.String("error_code"))
		h.token(jsontext.Uint(uint64(*e.ApplicationError)))
	}
	if e.ConnectionError != nil || e.ApplicationError != nil {
		h.token(jsontext.String("reason"))
		h.token(jsontext.String(e.Reason))
	}
	if e.Trigger != "" {
		h.token(jsontext.String("trigger"))
		h.token(jsontext.String(string(e.Trigger)))
	}
	h.token(jsontext.EndObject)
	return h.err
}

// String returns the code's qlog name, or "" for an unassigned code.
func (c TransportErrorCode) String() string {
	if c >= 0x100 && c <= 0x1ff {
		return fmt.Sprintf("crypto_error_%#x", uint16(c))
	}
	switch c {
	case 0x0:
		return "no_error"
	case 0x1:
		return "internal_error"
	case 0x2:
		return "connection_refused"
	case 0x3:
		return "flow_control_error"
	case 0x4:
		return "stream_limit_error"
	case 0x5:
		return "stream_state_error"
	case 0x6:
		return "final_size_error"
	case 0x7:
		return "frame_encoding_error"
	case 0x8:
		return "transport_parameter_error"
	case 0x9:
		return "connection_id_limit_error"
	case 0xa:
		return "protocol_violation"
	case 0xb:
		return "invalid_token"
	case 0xc:
		return "application_error"
	case 0xd:
		return "crypto_buffer_exceeded"
	case 0xe:
		return "key_update_error"
	case 0xf:
		return "aead_limit_reached"
	case 0x10:
		return "no_viable_path"
	}
	return ""
}

// MetricsUpdated is quic:recovery_metrics_updated: a snapshot of a connection's
// RTT and congestion state.
type MetricsUpdated struct {
	MinRTT           time.Duration
	SmoothedRTT      time.Duration
	LatestRTT        time.Duration
	RTTVariance      time.Duration
	CongestionWindow int
	BytesInFlight    int
	// PacketsInFlight is omitted when negative: photon counts bytes in
	// flight, not packets.
	PacketsInFlight int
}

func (MetricsUpdated) Name() string { return "quic:recovery_metrics_updated" }

func (e MetricsUpdated) Encode(enc *jsontext.Encoder, _ time.Time) error {
	h := helper{enc: enc}
	h.token(jsontext.BeginObject)
	if e.MinRTT != 0 {
		h.token(jsontext.String("min_rtt"))
		h.token(jsontext.Float(milliseconds(e.MinRTT)))
	}
	if e.SmoothedRTT != 0 {
		h.token(jsontext.String("smoothed_rtt"))
		h.token(jsontext.Float(milliseconds(e.SmoothedRTT)))
	}
	if e.LatestRTT != 0 {
		h.token(jsontext.String("latest_rtt"))
		h.token(jsontext.Float(milliseconds(e.LatestRTT)))
	}
	if e.RTTVariance != 0 || e.SmoothedRTT != 0 {
		h.token(jsontext.String("rtt_variance"))
		h.token(jsontext.Float(milliseconds(e.RTTVariance)))
	}
	h.token(jsontext.String("congestion_window"))
	h.token(jsontext.Uint(uint64(e.CongestionWindow)))
	h.token(jsontext.String("bytes_in_flight"))
	h.token(jsontext.Uint(uint64(e.BytesInFlight)))
	if e.PacketsInFlight >= 0 {
		h.token(jsontext.String("packets_in_flight"))
		h.token(jsontext.Uint(uint64(e.PacketsInFlight)))
	}
	h.token(jsontext.EndObject)
	return h.err
}

// PacketHeader is the part of a packet header that loss events name.
type PacketHeader struct {
	PacketType   PacketType
	PacketNumber uint64
}

func (p PacketHeader) encode(enc *jsontext.Encoder) error {
	h := helper{enc: enc}
	h.token(jsontext.BeginObject)
	packetType := p.PacketType
	if packetType == "" {
		packetType = PacketTypeUnknown
	}
	h.token(jsontext.String("packet_type"))
	h.token(jsontext.String(string(packetType)))
	if packetType != PacketTypeUnknown {
		h.token(jsontext.String("packet_number"))
		h.token(jsontext.Uint(p.PacketNumber))
	}
	h.token(jsontext.EndObject)
	return h.err
}

// PacketLost is quic:packet_lost.
type PacketLost struct {
	Header PacketHeader
	// PathID names the path on a multipath connection (RFC 10069), whose
	// paths each number their packets: it is written as "path_id".
	PathID           *uint64
	IsMTUProbePacket bool
	// Trigger is omitted when the rule isn't known: photon gives it for loss
	// its loss timer declares (time_threshold), not for loss an ACK reveals,
	// which either threshold may have declared.
	Trigger PacketLossReason
}

func (PacketLost) Name() string { return "quic:packet_lost" }

func (e PacketLost) Encode(enc *jsontext.Encoder, _ time.Time) error {
	h := helper{enc: enc}
	h.token(jsontext.BeginObject)
	h.token(jsontext.String("header"))
	h.do(func() error { return e.Header.encode(enc) })
	if e.PathID != nil {
		h.token(jsontext.String("path_id"))
		h.token(jsontext.Uint(*e.PathID))
	}
	if e.IsMTUProbePacket {
		h.token(jsontext.String("is_mtu_probe_packet"))
		h.token(jsontext.True)
	}
	if e.Trigger != "" {
		h.token(jsontext.String("trigger"))
		h.token(jsontext.String(string(e.Trigger)))
	}
	h.token(jsontext.EndObject)
	return h.err
}

func milliseconds(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1e6 }

// helper carries the first error across a run of tokens.
type helper struct {
	enc *jsontext.Encoder
	err error
}

func (h *helper) token(t jsontext.Token) {
	if h.err == nil {
		h.err = h.enc.WriteToken(t)
	}
}

func (h *helper) do(f func() error) {
	if h.err == nil {
		h.err = f()
	}
}
