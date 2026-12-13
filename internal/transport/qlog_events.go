package transport

import (
	"errors"
	"net/netip"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/qlog"
)

// Each recorder runs on the owner and returns at once when the connection
// isn't traced, before building anything.

// recordStarted records transport:connection_started.
func (c *Conn) recordStarted(local, remote netip.AddrPort) {
	if c.qlog == nil {
		return
	}
	c.qlog.RecordEvent(qlog.StartedConnection{Local: qlog.EndpointInfo(local), Remote: qlog.EndpointInfo(remote)})
}

// recordClosed records transport:connection_closed for the connection's
// terminal error, as quic-go does.
func (c *Conn) recordClosed(err error) {
	if c.qlog == nil {
		return
	}
	c.qlog.RecordEvent(closedEvent(err))
}

func closedEvent(err error) qlog.ConnectionClosed {
	e := qlog.ConnectionClosed{Initiator: qlog.InitiatorLocal}
	var application *ApplicationError
	var transport *ConnectionTransportError
	var negotiation *VersionNegotiationError
	switch {
	case errors.Is(err, ErrIdleTimeout), errors.Is(err, ErrHandshakeTimeout):
		e.Trigger = qlog.ConnectionCloseTriggerIdleTimeout
	case errors.Is(err, ErrStatelessReset):
		e.Initiator, e.Trigger = qlog.InitiatorRemote, qlog.ConnectionCloseTriggerStatelessReset
	case errors.As(err, &negotiation):
		e.Trigger = qlog.ConnectionCloseTriggerVersionMismatch
	case errors.As(err, &application):
		code := qlog.ApplicationErrorCode(application.ErrorCode)
		e.ApplicationError, e.Reason = &code, application.ErrorMessage
		if application.Remote {
			e.Initiator = qlog.InitiatorRemote
		}
	case errors.As(err, &transport):
		code := qlog.TransportErrorCode(transport.ErrorCode)
		e.ConnectionError, e.Reason = &code, transport.ErrorMessage
		if transport.Remote {
			e.Initiator = qlog.InitiatorRemote
		}
	default:
		code := qlog.TransportErrorCode(0x1) // INTERNAL_ERROR
		e.ConnectionError = &code
		if err != nil {
			e.Reason = err.Error()
		}
	}
	return e
}

var spacePacketTypes = [...]qlog.PacketType{initialSpace: qlog.PacketTypeInitial, handshakeSpace: qlog.PacketTypeHandshake, applicationSpace: qlog.PacketType1RTT}

// recordLost records recovery:packet_lost for each packet in lost, from
// space. timer says the loss timer, the time threshold, declared them; an
// ACK can declare loss by either threshold, so then no trigger is given.
func (c *Conn) recordLost(space int, lost []recovery.Packet, timer bool) {
	if c.qlog == nil || len(lost) == 0 {
		return
	}
	var trigger qlog.PacketLossReason
	if timer {
		trigger = qlog.PacketLossTimeThreshold
	}
	for _, p := range lost {
		c.qlog.RecordEvent(qlog.PacketLost{Header: qlog.PacketHeader{PacketType: spacePacketTypes[space], PacketNumber: p.Number}, IsMTUProbePacket: p.MTUProbe, Trigger: trigger})
	}
}

// recordMetrics records recovery:metrics_updated when the RTT, the
// congestion window or bytes in flight changed since the last record.
func (c *Conn) recordMetrics(rtt recovery.RTT, window, inFlight uint64) {
	if c.qlog == nil {
		return
	}
	m := qlog.MetricsUpdated{MinRTT: rtt.Minimum, SmoothedRTT: rtt.Smoothed, LatestRTT: rtt.Latest, RTTVariance: rtt.Variation, CongestionWindow: int(window), BytesInFlight: int(inFlight), PacketsInFlight: -1}
	if !rtt.Sampled {
		m.MinRTT, m.LatestRTT = 0, 0
	}
	if c.qlogMetricsSet && c.qlogMetrics == m {
		return
	}
	c.qlogMetrics, c.qlogMetricsSet = m, true
	c.qlog.RecordEvent(m)
}
