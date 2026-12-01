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
// reads, both on the path engine as every public connection is, and every packet each way is processed. It reports the CPU per
// data packet sent, building, sealing, receiving and acknowledging it
// included, which the Linux scoreboard's Bulk row spends about 10 us of on
// the sender alone (docs/PIPELINED_SENDS.md, "Result").
func BenchmarkEngineBulk(b *testing.B) {
	// The tests' reset-sync check would scan on every skipped sync.
	defer func(verify bool) { verifyResetSync = verify }(verifyResetSync)
	verifyResetSync = false
	c, peer, e := batchTestPair(b, wire.Version1, true)
	openWindow(c)
	id, err := c.OpenStream(false)
	if err != nil {
		b.Fatal(err)
	}
	local, remote := netip.MustParseAddrPort("127.0.0.1:5000"), netip.MustParseAddrPort("127.0.0.1:443")
	// The peer receives and replies through a network owner of its own, as
	// a server endpoint's connections do, so both directions take the path
	// engine.
	peer.config.EnableMigration = true
	owner, err := newNetworkOwner(peer, remote, local)
	if err != nil {
		b.Fatal(err)
	}
	if err := owner.activate(time.Unix(100, 0)); err != nil || peer.multipath == nil {
		b.Fatal("peer not on the path engine", err)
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
			if err := owner.receive(out.Data, remote, local, now); err != nil {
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
			_, _, reply, err := owner.next(now)
			if err != nil {
				b.Fatal(err)
			}
			if reply == nil {
				break
			}
			if _, _, err := e.handleNetworkDatagramECN(context.Background(), reply, local, remote, now, 0); err != nil {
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
