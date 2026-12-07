//go:build !linux

package transport

import "net"

// Only Linux queues ICMP errors for UDP sockets (IP_RECVERR); elsewhere
// sizes are found by probing alone.

func enableUDPErrorQueue(int, bool, bool) {}

func deferredSocketError(error) bool { return false }

func retryDeferredSocketError(*net.UDPConn, error, int) bool { return false }

func udpDroppedLocally(error) bool { return false }

func registerUDPErrorSink(*net.UDPConn, func(packetTooBig)) {}

func unregisterUDPErrorSink(*net.UDPConn) {}

func drainUDPErrorQueue(*net.UDPConn) {}
