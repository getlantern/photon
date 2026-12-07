//go:build !linux

package transport

import "net"

// Only Linux queues ICMP errors for UDP sockets (IP_RECVERR); elsewhere
// sizes are found by probing alone.

func enableUDPErrorQueue(int, bool, bool) errorQueueOptions { return errorQueueOptions{} }

type errorQueueOptions struct{ v4, v6 int }

func rememberUDPErrorQueue(*net.UDPConn, errorQueueOptions) {}

func disableUDPErrorQueue(*net.UDPConn) {}

func deferredSocketError(error) bool { return false }

func icmpOnlyError(error) bool { return false }

func udpDroppedLocally(error) bool { return false }

type deferredSend struct{}

func (*deferredSend) again(*net.UDPConn, error) bool { return false }

func (*deferredSend) settle(n, _ int, err error) (int, error) { return n, err }

type drained struct{ icmp, localTooBig bool }

func registerUDPErrorSink(*net.UDPConn, func(packetTooBig)) {}

func unregisterUDPErrorSink(*net.UDPConn) {}

func drainUDPErrorQueue(*net.UDPConn) drained { return drained{} }
