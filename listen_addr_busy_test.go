package quic

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
	"github.com/getlantern/photon/internal/wire"
)

// ListenAddr sends no Retry until half its connections are in use, then
// sends one to every unvalidated address.
func TestListenAddrRetriesWhenBusy(t *testing.T) {
	ct, st := dialTLS(t)
	ct.ServerName = "127.0.0.1"
	l, err := ListenAddr("127.0.0.1:0", st, &Config{Versions: []Version{Version1}, MaxConnections: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i, want := range []wire.PacketType{wire.Initial, wire.Retry} {
		socket, err := net.DialUDP("udp", nil, l.Addr().(*net.UDPAddr))
		if err != nil {
			t.Fatal(err)
		}
		defer socket.Close()
		odcid := fmt.Appendf(nil, "origin%02d", i)
		client, err := transport.NewConn(transport.Config{Version: Version1, TLS: ct, LocalCID: fmt.Appendf(nil, "client%02d", i), PeerCID: odcid, OriginalDCID: odcid, Parameters: wire.DefaultTransportParameters()})
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		if err := client.Start(ctx); err != nil {
			t.Fatal(err)
		}
		for {
			data, err := client.NextDatagram(time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if data == nil {
				break
			}
			if _, err := socket.Write(data); err != nil {
				t.Fatal(err)
			}
		}
		socket.SetReadDeadline(time.Now().Add(5 * time.Second))
		data := make([]byte, 2048)
		n, err := socket.Read(data)
		if err != nil {
			t.Fatal(i, err)
		}
		h, err := wire.ParseHeader(data[:n], 8)
		if err != nil || h.Type != want {
			t.Fatalf("client %d: server answered with packet type %v, want %v (%v)", i, h.Type, want, err)
		}
	}
}
