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
// peer reads of the stream once it has every segment, and how many stream
// bytes the batch carried. With inTail the batch has room for its packets,
// which must then be built in it, leaving storage untouched.
func buildBatch(t *testing.T, owned, deferSeal, inTail bool, payload int) (read []byte, carried, jobs, packets int) {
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
	var batchStorage []byte
	if inTail {
		storage = bytes.Repeat([]byte{0xa5}, 2048)
		batchStorage = make([]byte, 0, maxBatchBytes)
	}
	batch, built, sealJobsOut, err := e.extendBatchJobs(first, 64, storage, batchStorage, nil, nil, deferSeal, now)
	if err != nil {
		t.Fatal(err)
	}
	if inTail && !bytes.Equal(storage, bytes.Repeat([]byte{0xa5}, 2048)) {
		t.Fatal("a packet was built in storage, not in the batch's tail")
	}
	for _, p := range built {
		if p.item != nil {
			if f, ok := p.item.frame.(wire.StreamFrame); ok {
				carried += len(f.Data)
			}
		}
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
			read = append(read, buf[:n]...)
			if n == 0 || err != nil {
				break
			}
		}
	}
	return read, carried, len(sealJobsOut), len(built)
}

// A batch whose further packets the writer seals reaches the peer exactly
// as one the owner sealed: the peer reads every stream byte the batch
// carried, each the queued payload's, and the same bytes in both modes.
// Every packet but the first, which is sealed as it's built, has a job,
// including a shorter last one; on the base path and on the path engine,
// built in separate storage or in the batch itself.
func TestDeferredSealsMatchInline(t *testing.T) {
	for _, owned := range []bool{false, true} {
		for _, inTail := range []bool{false, true} {
			for _, payload := range []int{3*1400 + 300, 40 << 10} {
				t.Run(fmt.Sprintf("owned=%t/inTail=%t/payload=%d", owned, inTail, payload), func(t *testing.T) {
					inline, inlineCarried, noJobs, inlinePackets := buildBatch(t, owned, false, inTail, payload)
					deferred, carried, jobs, packets := buildBatch(t, owned, true, inTail, payload)
					if noJobs != 0 {
						t.Fatal("an inline batch left jobs:", noJobs)
					}
					if packets < 2 || jobs != packets-1 || packets != inlinePackets {
						t.Fatal("packets", packets, "jobs", jobs, "inline packets", inlinePackets)
					}
					for _, run := range []struct {
						name    string
						read    []byte
						carried int
					}{{"inline", inline, inlineCarried}, {"deferred", deferred, carried}} {
						if run.carried == 0 || len(run.read) != run.carried {
							t.Fatal("the peer read", len(run.read), "of the", run.carried, "stream bytes the", run.name, "batch carried")
						}
						if !bytes.Equal(run.read, bytes.Repeat([]byte{7}, run.carried)) {
							t.Fatal("the peer read other bytes than the queued payload from the", run.name, "batch")
						}
					}
					if !bytes.Equal(deferred, inline) {
						t.Fatal("the deferred and inline batches delivered different bytes")
					}
				})
			}
		}
	}
}
