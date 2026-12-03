package transport

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

// A runtime that adopts a connection with streams already open attaches
// them to its wake batch too: inside a burst their Push defers the
// reader's wake to the burst's end, as a new stream's does.
func TestInstallWakeBatchCoversOpenStreams(t *testing.T) {
	c, _, _ := batchTestPair(t, wire.Version1)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	s := c.streams.objects[id]
	if s == nil || s.receive == nil {
		t.Fatal("no receive state for an open bidirectional stream")
	}
	var b stream.WakeBatch
	c.installWakeBatch(&b)
	if c.config.wakes != &b {
		t.Fatal("the connection's later streams wouldn't get the batch")
	}
	_, _, wait, _ := s.receive.ReadWait(make([]byte, 16), false)
	if wait == nil {
		t.Fatal("empty stream did not wait")
	}
	b.Begin()
	if err := s.receive.Push(0, []byte("data"), false); err != nil {
		t.Fatal(err)
	}
	select {
	case <-wait:
		t.Fatal("an already-open stream woke its reader inside the burst")
	default:
	}
	b.Flush()
	select {
	case <-wait:
	default:
		t.Fatal("Flush did not wake the already-open stream's reader")
	}
}

// A connection admitted with a configuration its selector built afresh
// keeps the runtime's wake batch, which the selector can't see.
func TestAdmissionKeepsWakeBatchFromAFreshConfig(t *testing.T) {
	client, unused := testPair(t, wire.Version1)
	unused.Close()
	var b stream.WakeBatch
	template := Config{Version: wire.Version1, TLS: unused.config.TLS, Parameters: wire.DefaultTransportParameters(), wakes: &b}
	template.ConfigureClient = func(config Config, _ netip.AddrPort) (Config, error) {
		return Config{Version: config.Version, TLS: config.TLS, Parameters: config.Parameters}, nil
	}
	codec, _ := token.NewRetryTokens([32]byte{9}, nil, time.Minute)
	addr := netip.MustParseAddrPort("192.0.2.1:1234")
	now := time.Unix(100, 0)
	_, retry, err := AdmitInitial(context.Background(), template, codec, drain(t, client, now)[0], addr, now)
	if err != nil || len(retry) == 0 {
		t.Fatal("Retry", err)
	}
	if err := client.HandleDatagram(retry, now); err != nil {
		t.Fatal(err)
	}
	server, _, err := AdmitInitial(context.Background(), template, codec, drain(t, client, now)[0], addr, now)
	if err != nil || server == nil {
		t.Fatal("admission", err)
	}
	defer server.Close()
	if server.config.wakes != &b {
		t.Fatal("the fresh configuration dropped the runtime's wake batch")
	}
}
