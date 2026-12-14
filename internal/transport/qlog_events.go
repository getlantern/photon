package transport

import (
	"errors"
	"net/netip"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/qlog"
)

// Each recorder runs on the owner and returns at once when the connection
// isn't traced, before building anything.

// recordStarted records quic:connection_started.
// It records once: a connection's first event names its addresses. A
// wildcard socket's unspecified address is recorded as unknown, not as an
// address the connection uses.
func (c *Conn) recordStarted(local, remote netip.AddrPort) {
	if c.qlog == nil || c.qlogStarted {
		return
	}
	if local.Addr().IsUnspecified() {
		local = netip.AddrPort{}
	}
	c.qlogStarted = true
	c.qlog.RecordEvent(qlog.StartedConnection{Local: qlog.EndpointInfo(local), Remote: qlog.EndpointInfo(remote)})
}

// recordClosed records quic:connection_closed for the connection's
// terminal error, as quic-go does.
func (c *Conn) recordClosed(err error) {
	if c.qlog == nil {
		return
	}
	// A connection that ends before it reaches a socket, such as a dial whose
	// local port is taken, still has its trace begin with a start, though
	// with its addresses unknown.
	c.recordStarted(netip.AddrPort{}, netip.AddrPort{})
	c.qlog.RecordEvent(closedEvent(err))
}

func closedEvent(err error) qlog.ConnectionClosed {
	e := qlog.ConnectionClosed{Initiator: qlog.InitiatorLocal}
	var application *ApplicationError
	var transport *ConnectionTransportError
	var negotiation *VersionNegotiationError
	switch {
	case errors.Is(err, ErrEndpointClosed):
		// Its endpoint shut down: no protocol error.
		e.Trigger = qlog.ConnectionCloseTriggerAborted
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

// noPath marks a loss outside the multipath engine's paths.
const noPath = ^uint64(0)

// recordLost records quic:packet_lost for each packet in lost, from space
// and, on a connection that negotiated multipath, path. timer says the loss
// timer, the time threshold, declared them; an ACK can declare loss by either
// threshold, so then no trigger is given.
func (c *Conn) recordLost(space int, lost []recovery.Packet, timer bool, path uint64) {
	if c.qlog == nil || len(lost) == 0 {
		return
	}
	c.recordStarted(netip.AddrPort{}, netip.AddrPort{}) // a connection driven without a socket
	var trigger qlog.PacketLossReason
	if timer {
		trigger = qlog.PacketLossTimeThreshold
	}
	var pathID *uint64
	if path != noPath && c.multipath != nil && !c.multipath.baseOnly {
		// A copy: taking path's own address would move the parameter to the
		// heap on every call, traced or not.
		id := path
		pathID = &id
	}
	for _, p := range lost {
		packetType := spacePacketTypes[space]
		if p.EarlyData {
			packetType = qlog.PacketType0RTT
		}
		c.qlog.RecordEvent(qlog.PacketLost{Header: qlog.PacketHeader{PacketType: packetType, PacketNumber: p.Number}, PathID: pathID, IsMTUProbePacket: p.MTUProbe, Trigger: trigger})
	}
}

// refreshMetrics records the metrics the connection reports, as they are
// now: after a rejected write took its packets back out of flight, say.
func (c *Conn) refreshMetrics() {
	if c.qlog == nil {
		return
	}
	if c.multipath == nil {
		if c.recovery != nil && c.congestion != nil {
			c.recordMetrics(c.recovery.RTT, c.congestion.Window(), c.recovery.BytesInFlight)
		}
		return
	}
	if id, ok := c.survivingPath(^uint64(0)); ok {
		if app := c.multipath.path(id).application; app != nil {
			c.recordMetrics(app.sent.RTT, app.congestion.Window(), app.sent.BytesInFlight)
		}
	}
}

// metricsPath reports whether path is the one the path engine's metrics
// follow: the one ConnectionStats reports (publishStatistics).
func (c *Conn) metricsPath(path uint64) bool {
	if c.qlog == nil {
		return false
	}
	id, ok := c.survivingPath(^uint64(0))
	return ok && id == path
}

// recordMetrics records quic:recovery_metrics_updated when the RTT, the
// congestion window or bytes in flight changed since the last record.
func (c *Conn) recordMetrics(rtt recovery.RTT, window, inFlight uint64) {
	if c.qlog == nil {
		return
	}
	c.recordStarted(netip.AddrPort{}, netip.AddrPort{}) // a connection driven without a socket
	m := qlog.MetricsUpdated{MinRTT: rtt.Minimum, SmoothedRTT: rtt.Smoothed, LatestRTT: rtt.Latest, RTTVariance: rtt.Variation, CongestionWindow: int(window), BytesInFlight: int(inFlight), PacketsInFlight: -1}
	if !rtt.Sampled {
		// The initial estimates aren't measurements: give no RTT until there
		// is a sample.
		m.MinRTT, m.LatestRTT, m.SmoothedRTT, m.RTTVariance = 0, 0, 0, 0
	}
	if c.qlogMetricsSet && c.qlogMetrics == m {
		return
	}
	c.qlogMetrics, c.qlogMetricsSet = m, true
	c.qlog.RecordEvent(m)
}
