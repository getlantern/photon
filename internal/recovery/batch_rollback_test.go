package recovery

import (
	"errors"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

type sentSnapshot struct {
	inFlight          uint64
	eliciting         int
	packets           int
	ecnSent           [2]uint64
	ecnPending        int
	ecnPath           ECNPath
	history           int
	lastEliciting     time.Time
	previousEliciting time.Time
}

func snapshotSent(r *Sent) sentSnapshot {
	s := &r.spaces[Application]
	return sentSnapshot{r.BytesInFlight, s.eliciting, s.ledger.len(), s.ecnSent, len(s.ecnPending), r.ecnPath, r.history.order.Len(), s.lastEliciting, s.previousEliciting}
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
	r.EnableECN()
	start := time.Unix(1000, 0)
	sendTest(t, r, Packet{SentAt: start, Bytes: 1280, AckEliciting: true, InFlight: true, ECN: ECT0})
	sendTest(t, r, Packet{SentAt: start.Add(time.Millisecond), Bytes: 1280, AckEliciting: true, InFlight: true})
	before := snapshotSent(r)
	if before.ecnPending != 1 || before.ecnPath.count != 1 || before.ecnPath.state != ECNTesting {
		t.Fatal("ECN isn't testing with one probe before the batch:", before.ecnPending, before.ecnPath.count, before.ecnPath.state)
	}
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
		if !r.spaces[Application].rejected.contains(pn) {
			t.Fatal("packet", pn, "not marked rejected")
		}
	}
	ev, err := r.OnACK(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: first, Largest: first + 3}}}, at.Add(10*time.Millisecond), 0, 0, true)
	if !errors.Is(err, ErrACK) {
		t.Fatal("an ACK of rejected packets was accepted:", err)
	}
	if len(ev.Acked) != 0 {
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
	if r.BytesInFlight != inFlight || s.ledger.len() != 3 || len(s.ecnPending) != 0 || s.ecnSent != [2]uint64{} || r.ecnPath.state != ECNFailed {
		t.Fatal("after rollback", r.BytesInFlight, s.ledger.len(), len(s.ecnPending), s.ecnSent, r.ecnPath.state)
	}
	for pn, ok := s.ledger.first(); ok; pn, ok = s.ledger.after(pn) {
		if s.ledger.get(pn).packet.ECN != NotECT {
			t.Fatal("a packet kept its marking")
		}
	}
}

// A rejected batch's numbers were never on the wire, so they don't count
// toward the packet-reordering threshold: acknowledging the packet after the
// batch doesn't make the packet before it lost.
func TestRejectedBatchDoesNotWidenTheLossGap(t *testing.T) {
	r, _ := NewSent(64)
	at := time.Unix(1000, 0)
	large := Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true}
	sendTest(t, r, large)
	before := r.spaces[Application].next - 1
	r.CheckpointBatch()
	for range 4 {
		sendTest(t, r, large)
	}
	if !r.RejectBatch(4) {
		t.Fatal("batch refused")
	}
	sendTest(t, r, large)
	after := r.spaces[Application].next - 1
	now := at.Add(time.Millisecond)
	if _, err := r.OnACK(Application, wire.AckFrame{Ranges: []wire.AckRange{{Smallest: after, Largest: after}}}, now, 0, 0, true); err != nil {
		t.Fatal(err)
	}
	if lost := r.DetectLoss(Application, now); len(lost) != 0 {
		t.Fatal("packet", before, "declared lost across a rejected batch")
	}
	if r.spaces[Application].ledger.get(before) == nil {
		t.Fatal("packet", before, "left the ledger")
	}
}

// A batch that takes the path to its tenth ECN probe ends testing. Rejecting
// it gives the probes back: the path is testing again with its earlier seven,
// so unsent packets don't spend the probing budget.
func TestRejectBatchRestoresTheECNProbeBudget(t *testing.T) {
	r, _ := NewSent(64)
	r.EnableECN()
	at := time.Unix(1000, 0)
	marked := Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true, ECN: ECT0}
	for range 7 {
		sendTest(t, r, marked)
	}
	before := snapshotSent(r)
	r.CheckpointBatch()
	for range 4 {
		sendTest(t, r, marked)
	}
	if r.ecnPath.state != ECNUnknown || r.ecnPath.count != 10 {
		t.Fatal("the batch didn't end ECN testing:", r.ecnPath.state, r.ecnPath.count)
	}
	if !r.RejectBatch(4) {
		t.Fatal("batch refused")
	}
	if got := snapshotSent(r); got != before {
		t.Fatalf("after rollback %+v, before the batch %+v", got, before)
	}
	if r.ecnPath.state != ECNTesting || r.ecnPath.count != 7 {
		t.Fatal("probe budget not restored:", r.ecnPath.state, r.ecnPath.count)
	}
}

// A batch that is the space's latest packets but carries no ECN evidence
// (sent unmarked) has no marking to withdraw: RejectBatchECN refuses, and
// nothing changes.
func TestRejectBatchECNRefusesUnmarkedPackets(t *testing.T) {
	r, _ := NewSent(64)
	at := time.Unix(1000, 0)
	r.CheckpointBatch()
	for range 3 {
		sendTest(t, r, Packet{SentAt: at, Bytes: 1400, AckEliciting: true, InFlight: true})
	}
	before := snapshotSent(r)
	if r.RejectBatchECN(3) {
		t.Fatal("withdrew a marking the batch never had")
	}
	if snapshotSent(r) != before {
		t.Fatal("a refusal changed state")
	}
}
