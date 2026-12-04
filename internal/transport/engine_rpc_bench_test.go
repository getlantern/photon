package transport

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// BenchmarkEngineRPC measures the engine's cost per request and response,
// with no sockets: each op opens a stream, sends a small request with FIN,
// and the peer accepts it, reads it and answers with a small response with
// FIN. Where BenchmarkEngineBulk shows the cost per full packet, this shows
// the fixed cost of each send and receive pass, which the scoreboard's RPC
// row is made of.
//
// "path" and "base" are as in BenchmarkEngineBulk.
func BenchmarkEngineRPC(b *testing.B) {
	b.Run("path", func(b *testing.B) { benchmarkEngineRPC(b, true) })
	b.Run("base", func(b *testing.B) { benchmarkEngineRPC(b, false) })
}

func benchmarkEngineRPC(b *testing.B, onPath bool) {
	defer func(verify bool) { verifyResetSync = verify }(verifyResetSync)
	verifyResetSync = false
	// The public default stream limit, so credit flows as it does there.
	p := batchParameters()
	p.InitialMaxStreamsBidi = 100
	c, peer, e := batchTestPairWith(b, wire.Version1, p, onPath)
	local, remote := netip.MustParseAddrPort("127.0.0.1:5000"), netip.MustParseAddrPort("127.0.0.1:443")
	receive := func(data []byte, now time.Time) error { return peer.HandleDatagram(data, now) }
	reply := func(now time.Time) ([]byte, error) { return peer.NextDatagram(now) }
	if onPath {
		peer.config.EnableMigration = true
		owner, err := newNetworkOwner(peer, remote, local)
		if err != nil {
			b.Fatal(err)
		}
		if err := owner.activate(time.Unix(100, 0)); err != nil || peer.multipath == nil {
			b.Fatal("peer not on the path engine", err)
		}
		receive = func(data []byte, now time.Time) error { return owner.receive(data, remote, local, now) }
		reply = func(now time.Time) ([]byte, error) {
			_, _, data, err := owner.next(now)
			return data, err
		}
	} else if c.multipath != nil || peer.multipath != nil {
		b.Fatal("not on the base path")
	}
	request, response := make([]byte, 64), make([]byte, 256)
	read := make([]byte, 4096)
	now := time.Unix(200, 0)
	var packets int
	var storage [2048]byte
	var outbound Outbound
	var base outboundBaseLarge
	send := func() {
		for {
			out, err := e.nextDatagramInto(now, &outbound, storage[:], &base)
			if err != nil {
				b.Fatal(err)
			}
			if out == nil {
				return
			}
			packets++
			if err := receive(out.Data, now); err != nil {
				b.Fatal(err)
			}
		}
	}
	answer := func() {
		for {
			data, err := reply(now)
			if err != nil {
				b.Fatal(err)
			}
			if data == nil {
				return
			}
			packets++
			if _, _, err := e.handleNetworkDatagramECN(context.Background(), data, local, remote, now, 0); err != nil {
				b.Fatal(err)
			}
		}
	}
	drain := func(conn *Conn, id uint64) int {
		total := 0
		for {
			n, err := conn.ReadStream(id, read)
			total += n
			if n == 0 || err != nil {
				return total
			}
		}
	}
	// Timers fire as the run loop fires them: delayed ACKs and owed stream
	// credit wait for them.
	expire := func() {
		for _, conn := range []*Conn{c, peer} {
			if d := conn.RecoveryDeadline(); !d.IsZero() && !now.Before(d) {
				if err := conn.HandleTimeout(now); err != nil {
					b.Fatal(err)
				}
			}
		}
	}
	released := func(error) {}
	rpc := func() {
		expire()
		id, err := c.OpenStream(false)
		if err != nil {
			b.Fatal(err)
		}
		// As the public API does, each stream is released once both sides
		// are done, which returns its credit.
		if err := c.AutoReleaseStream(id, released); err != nil {
			b.Fatal(err)
		}
		if _, err := c.WriteStream(id, request, true); err != nil {
			b.Fatal(err)
		}
		send()
		sid, err := peer.AcceptStream(false)
		if err != nil {
			b.Fatal(err)
		}
		if err := peer.AutoReleaseStream(sid, released); err != nil {
			b.Fatal(err)
		}
		if n := drain(peer, sid); n != len(request) {
			b.Fatal("request", n)
		}
		if _, err := peer.WriteStream(sid, response, true); err != nil {
			b.Fatal(err)
		}
		answer()
		if n := drain(c, id); n != len(response) {
			b.Fatal("response", n)
		}
		now = now.Add(100 * time.Microsecond)
	}
	for range 200 {
		rpc()
	}
	packets = 0
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rpc()
	}
	b.StopTimer()
	b.ReportMetric(float64(packets)/float64(b.N), "packets/op")
}
