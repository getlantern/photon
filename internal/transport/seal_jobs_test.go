package transport

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/packet"
	"github.com/getlantern/photon/internal/wire"
)

// buildBatch builds a batch on a fresh pair, its further packets' seals
// deferred or not, seals any jobs as the writer would, and returns what the
// peer reads of the stream once it has every segment.
func buildBatch(t *testing.T, owned, deferSeal bool, payload int) (read int, jobs, packets int) {
	t.Helper()
	c, peer, e := batchTestPair(t, wire.Version1, owned)
	openWindow(c)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, bytes.Repeat([]byte{7}, payload), true)
	now := time.Unix(101, 0)
	first, err := e.NextDatagram(now)
	if err != nil || first == nil || !e.batchable(first) {
		t.Fatal("no batchable first packet", err)
	}
	first.Data = bytes.Clone(first.Data)
	storage := make([]byte, 0, 2048)
	batch, built, sealJobsOut, err := e.extendBatchJobs(first, 64, storage, nil, nil, nil, deferSeal, now)
	if err != nil {
		t.Fatal(err)
	}
	var scratch packet.Scratch
	if err := sealJobs(&scratch, batch, sealJobsOut); err != nil {
		t.Fatal("sealing the jobs:", err)
	}
	segment := len(first.Data)
	for start := 0; start < len(batch); start += segment {
		if err := peer.HandleDatagram(batch[start:min(start+segment, len(batch))], now); err != nil {
			t.Fatal("the peer rejected segment", start/segment, err)
		}
	}
	if s := peer.streams.objects[id]; s != nil && s.receive != nil {
		buf := make([]byte, payload)
		for {
			n, err, _, _ := s.receive.ReadWait(buf, false)
			read += n
			if n == 0 || err != nil {
				break
			}
		}
	}
	return read, len(sealJobsOut), len(built)
}

// A batch whose further packets the writer seals reaches the peer exactly
// as one the owner sealed: the peer reads the same stream bytes from it.
// Every packet but the first, which is sealed as it's built, has a job,
// including a shorter last one; on the base path and on the path engine.
func TestDeferredSealsMatchInline(t *testing.T) {
	for _, owned := range []bool{false, true} {
		for _, payload := range []int{3*1400 + 300, 40 << 10} {
			t.Run(fmt.Sprintf("owned=%t/payload=%d", owned, payload), func(t *testing.T) {
				inline, noJobs, inlinePackets := buildBatch(t, owned, false, payload)
				deferred, jobs, packets := buildBatch(t, owned, true, payload)
				if noJobs != 0 {
					t.Fatal("an inline batch left jobs:", noJobs)
				}
				if packets < 2 || jobs != packets-1 || packets != inlinePackets {
					t.Fatal("packets", packets, "jobs", jobs, "inline packets", inlinePackets)
				}
				if inline == 0 || deferred != inline {
					t.Fatal("the peer read", deferred, "bytes from the deferred batch,", inline, "from the inline one")
				}
			})
		}
	}
}
