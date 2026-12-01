package recovery

import (
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

type sentSnapshot struct {
	inFlight          uint64
	eliciting         int
	packets           int
	ecnSent           [2]uint64
	history           int
	lastEliciting     time.Time
	previousEliciting time.Time
}

func snapshotSent(r *Sent) sentSnapshot {
	s := &r.spaces[Application]
	return sentSnapshot{r.BytesInFlight, s.eliciting, len(s.packets), s.ecnSent, len(r.history.index), s.lastEliciting, s.previousEliciting}
}

func sendTest(t *testing.T, r *Sent, p Packet) {
	t.Helper()
	p.Number = r.spaces[Application].next
	if err := r.OnSent(Application, p); err != nil {
		t.Fatal(err)
	}
}

// A rejected batch, full-size packets with a short tail and an ACK-only
// packet, is cancelled whole: recovery's state is back to what it was before
// the batch was built, and an ACK naming its packets acknowledges nothing.
func TestRejectBatchRestoresTheCheckpoint(t *testing.T) {
	r, err := NewSent(64)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1000, 0)
	sendTest(t, r, Packet{SentAt: start, Bytes: 1280, AckEliciting: true, InFlight: true})
	sendTest(t, r, Packet{SentAt: start.Add(time.Millisecond), Bytes: 1280, AckEliciting: true, InFlight: true})
	before := snapshotSent(r)
	r.CheckpointBatch()
	first := r.spaces[Application].next
	at := start.Add(2 * time.Millisecond)
	sendTest(t, r, Packet{SentAt: at, Bytes: 1452, AckEliciting: true, InFlight: true, ECN: ECT0})
	sendTest(t, r, Packet{SentAt: at, Bytes: 1452, AckEliciting: true, InFlight: true, ECN: ECT0})
	sendTest(t, r, Packet{SentAt: at, Bytes: 40})                                                 // ACK only
	sendTest(t, r, Packet{SentAt: at, Bytes: 900, AckEliciting: true, InFlight: true, ECN: ECT0}) // short tail
	if !r.RejectBatch(4) {
		t.Fatal("batch refused")
	}
	if got := snapshotSent(r); got != before {
		t.Fatalf("after rollback %+v, before the batch %+v", got, before)
	}
	for pn := first; pn < first+4; pn++ {
		if _, ok := r.spaces[Application].rejected[pn]; !ok {
			t.Fatal("packet", pn, "not marked rejected")
		}
	}
	ev, err := r.OnACK(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: first, Largest: first + 3}}}, at.Add(10*time.Millisecond), 0, 0, true)
	if err == nil && len(ev.Acked) != 0 {
		t.Fatal("rejected packets were acknowledged", len(ev.Acked))
	}
	if r.RejectBatch(4) {
		t.Fatal("a batch was rejected twice")
	}
}

// A batch that isn't exactly the space's packets since the checkpoint, or
// that holds an MTU probe, is refused, and nothing changes.
func TestRejectBatchRefuses(t *testing.T) {
	at := time.Unix(1000, 0)
	large := Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true, ECN: ECT0}
	for _, tc := range []struct {
		name  string
		build func(*Sent)
		n     int
	}{
		{"no checkpoint", func(r *Sent) { sendTest(t, r, large) }, 1},
		{"more packets than the batch", func(r *Sent) { r.CheckpointBatch(); sendTest(t, r, large); sendTest(t, r, large) }, 1},
		{"fewer packets than the batch", func(r *Sent) { r.CheckpointBatch(); sendTest(t, r, large) }, 2},
		{"an ECN-marked MTU probe", func(r *Sent) {
			r.CheckpointBatch()
			sendTest(t, r, large)
			probe := large
			probe.MTUProbe = true
			sendTest(t, r, probe)
		}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := NewSent(64)
			tc.build(r)
			before := snapshotSent(r)
			if r.RejectBatch(tc.n) || r.RejectBatchECN(tc.n) {
				t.Fatal("accepted")
			}
			if got := snapshotSent(r); got != before {
				t.Fatalf("a refused rollback changed state: %+v, was %+v", got, before)
			}
		})
	}
}

// Withdrawing a batch's ECN marking keeps its packets in flight, unmarked,
// and fails ECN on the path, as RejectECNMarking does for one packet.
func TestRejectBatchECN(t *testing.T) {
	r, _ := NewSent(64)
	at := time.Unix(1000, 0)
	r.CheckpointBatch()
	for range 3 {
		sendTest(t, r, Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true, ECN: ECT0})
	}
	inFlight := r.BytesInFlight
	if !r.RejectBatchECN(3) {
		t.Fatal("refused")
	}
	s := &r.spaces[Application]
	if r.BytesInFlight != inFlight || len(s.packets) != 3 || len(s.ecnPending) != 0 || s.ecnSent != [2]uint64{} || r.ecnPath.state != ECNFailed {
		t.Fatal("after rollback", r.BytesInFlight, len(s.packets), len(s.ecnPending), s.ecnSent, r.ecnPath.state)
	}
	for _, p := range s.packets {
		if p.ECN != NotECT {
			t.Fatal("a packet kept its marking")
		}
	}
}
