package quic

import (
	"testing"

	"github.com/getlantern/photon/internal/transport"
)

// An endpoint advertises the read buffer's size as its max_udp_payload_size,
// so peers send nothing its readers would truncate.
func TestAdvertisedMaxUDPPayload(t *testing.T) {
	_, params, err := prepareConfig(&Config{})
	if err != nil {
		t.Fatal(err)
	}
	if params.MaxUDPPayloadSize != transport.MaxReceivedUDPPayload {
		t.Fatal("advertised", params.MaxUDPPayloadSize)
	}
}
