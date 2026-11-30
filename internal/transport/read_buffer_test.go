package transport

import (
	"context"
	"testing"
	"time"
)

// Readers take datagrams up to MaxReceivedUDPPayload until the application
// reads raw packets, which may be any size.
func TestRawReceptionEnablesLargeReads(t *testing.T) {
	s := testUDPServer(t)
	if s.largeReads.Load() {
		t.Fatal("large reads before raw reception")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	s.ReadNonQUICPacket(ctx, make([]byte, 16))
	if !s.largeReads.Load() {
		t.Fatal("raw reception left reads limited")
	}
}
