package transport

import (
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// TestPreferredMigrationReturnsToHandshakeAddress: a server can advertise
// its handshake address as its preferred address in that family. After the
// client has moved to the other family's preferred address, it acted on
// preferred_address, so disable_active_migration no longer bars sending to
// the handshake address from a new local one (RFC 9000, section 9).
func TestPreferredMigrationReturnsToHandshakeAddress(t *testing.T) {
	handshake := netip.MustParseAddrPort("192.0.2.2:443")
	v6 := netip.MustParseAddrPort("[2001:db8::3]:8443")
	address := wire.PreferredAddress{ConnectionID: []byte("prefer01"), StatelessResetToken: [16]byte{19}}
	address.IPv4, address.IPv4Port = handshake.Addr().As4(), handshake.Port()
	address.IPv6, address.IPv6Port = v6.Addr().As16(), v6.Port()
	client, _, _ := preferredAddressPair(t, wire.Version1, address)
	if err := client.activateBasePath(netip.MustParseAddrPort("[2001:db8::1]:4000"), v6); err != nil {
		t.Fatal(err)
	}
	client.handshakeRemote = handshake
	client.peerParams.DisableActiveMigration = true
	back := netip.MustParseAddrPort("192.0.2.1:4000")
	if _, err := client.preparePreferredMigration(back, handshake, time.Unix(101, 0)); err != nil {
		t.Fatal("return to the handshake family's preferred address", err)
	}
	if remote, cross, err := client.crossFamilyRemote(0, back); err != nil || !cross || remote != handshake {
		t.Fatal("cross-family target", remote, cross, err)
	}
}
