package transport

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// BenchmarkEngineBulk measures the engine's cost per packet for a bulk
// transfer, with no sockets: one connection writes a stream that its peer
// reads, and every packet each way is processed. It reports the CPU per
// data packet sent, building, sealing, receiving and acknowledging it
// included, which the Linux scoreboard's Bulk row spends about 10 us of on
// the sender alone (docs/PIPELINED_SENDS.md, "Result").
//
// "path" runs both connections on the path engine, as a connection with a
// network owner is; "base" runs both on the base path. The difference is
// the path engine's own cost for a connection with one path.
func BenchmarkEngineBulk(b *testing.B) {
	b.Run("path", func(b *testing.B) { benchmarkEngineBulk(b, true) })
	b.Run("base", func(b *testing.B) { benchmarkEngineBulk(b, false) })
}

func benchmarkEngineBulk(b *testing.B, onPath bool) {
	// The tests' reset-sync check would scan on every skipped sync.
	defer func(verify bool) { verifyResetSync = verify }(verifyResetSync)
	verifyResetSync = false
	c, peer, e := batchTestPair(b, wire.Version1, onPath)
	openWindow(c)
	id, err := c.OpenStream(false)
	if err != nil {
		b.Fatal(err)
	}
	local, remote := netip.MustParseAddrPort("127.0.0.1:5000"), netip.MustParseAddrPort("127.0.0.1:443")
	// On the path engine, the peer receives and replies through a network
	// owner of its own, as a server endpoint's connections do.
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
	chunk := make([]byte, 16<<10)
	read := make([]byte, 64<<10)
	now := time.Unix(200, 0)
	var packets, bytes int
	// The owner's reusable storage, as UDPServer.run passes it.
	var storage [2048]byte
	var outbound Outbound
	var base outboundBaseLarge
	step := func() {
		// The application writes what flow control allows.
		for {
			n, err := c.WriteStream(id, chunk, false)
			if err != nil || n == 0 {
				break
			}
		}
		// The sender sends what it can, and the peer takes it in.
		for {
			out, err := e.nextDatagramInto(now, &outbound, storage[:], &base)
			if err != nil {
				b.Fatal(err)
			}
			if out == nil {
				break
			}
			packets++
			bytes += len(out.Data)
			if err := receive(out.Data, now); err != nil {
				b.Fatal(err)
			}
		}
		for {
			n, err := peer.ReadStream(id, read)
			if n == 0 || err != nil {
				break
			}
		}
		// The peer acknowledges and grants credit; the sender takes it in.
		for {
			data, err := reply(now)
			if err != nil {
				b.Fatal(err)
			}
			if data == nil {
				break
			}
			if _, _, err := e.handleNetworkDatagramECN(context.Background(), data, local, remote, now, 0); err != nil {
				b.Fatal(err)
			}
		}
		now = now.Add(time.Millisecond)
	}
	for range 50 { // past slow start and the first flow-control updates
		step()
	}
	packets, bytes = 0, 0
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		step()
	}
	b.StopTimer()
	if packets == 0 {
		b.Fatal("nothing sent")
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(packets), "ns/packet")
	b.ReportMetric(float64(packets)/float64(b.N), "packets/op")
	b.ReportMetric(float64(bytes)/float64(packets), "B/packet")
}
