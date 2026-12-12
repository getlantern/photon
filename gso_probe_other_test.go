//go:build !linux

package quic

import "testing"

func kernelSegments(*testing.T) bool { return false }
