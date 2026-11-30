package transport

import (
	"slices"
	"testing"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// threeItemPacket is a ledger entry for a packet carrying three frames, the
// last already delivered by another packet.
func threeItemPacket() (sentPacket, []*sendItem) {
	a := &sendItem{frame: wire.MaxDataFrame{Maximum: 1}, bytes: 3}
	b := &sendItem{frame: wire.StreamFrame{StreamID: 0, Data: []byte("b")}, bytes: 1}
	c := &sendItem{frame: wire.PingFrame{}, acked: true}
	return sentPacket{first: a, rest: []*sendItem{b, c}}, []*sendItem{a, b, c}
}

func TestSentPacketItems(t *testing.T) {
	packet, items := threeItemPacket()
	if got := slices.Collect(packet.items()); !slices.Equal(got, items) {
		t.Fatal("items out of packet order", got)
	}
	if packet.acked() || packet.only() != nil {
		t.Fatal("a packet with undelivered items reported delivered, or as one item")
	}
	items[0].acked, items[1].acked = true, true
	if !packet.acked() {
		t.Fatal("a packet whose items are all delivered reported undelivered")
	}
	if one := onePacket(items[0]); one.only() != items[0] || slices.Collect(sentPacket{}.items()) != nil {
		t.Fatal("one-item and empty entries")
	}
}

// An ACK of a multi-frame packet completes each undelivered item once and
// removes the entry.
func TestACKCompletesEveryItemOfAPacket(t *testing.T) {
	packet, items := threeItemPacket()
	s := &numberSpace{sent: map[uint64]sentPacket{5: packet}}
	var completed []*sendItem
	complete := func(item *sendItem) error { completed = append(completed, item); return nil }
	ack := wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 5, Largest: 5}}}
	if err := acknowledgeItems(s, ack, []recovery.Packet{{Number: 5}}, complete); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(completed, items[:2]) || !items[0].acked || !items[1].acked || len(s.sent) != 0 {
		t.Fatal("ACK of a multi-frame packet", completed, len(s.sent))
	}
}

// A late ACK of a packet recovery no longer tracks completes all its items;
// without one, the entry stays until every item is delivered some other way.
func TestUntrackedMultiItemPacket(t *testing.T) {
	packet, items := threeItemPacket()
	s := &numberSpace{sent: map[uint64]sentPacket{5: packet}, untracked: map[uint64]struct{}{5: {}}}
	complete := func(*sendItem) error { return nil }
	other := wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 9, Largest: 9}}}
	items[0].acked = true // delivered by a retransmission
	if err := acknowledgeItems(s, other, nil, complete); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.sent[5]; !ok {
		t.Fatal("an entry with an undelivered item left the ledger")
	}
	late := wire.AckFrame{Ranges: []wire.AckRange{{Smallest: 5, Largest: 5}}}
	if err := acknowledgeItems(s, late, nil, complete); err != nil {
		t.Fatal(err)
	}
	if !items[1].acked || len(s.sent) != 0 || len(s.untracked) != 0 {
		t.Fatal("late ACK of a multi-frame packet", items[1].acked, len(s.sent), len(s.untracked))
	}
}

// Loss requeues every undelivered item of the packet, in packet order; a
// path's detach and pruning see every item too.
func TestLossAndDetachSeeEveryItem(t *testing.T) {
	packet, items := threeItemPacket()
	s := &numberSpace{sent: map[uint64]sentPacket{5: packet}}
	queueLostItems(s, s, []recovery.Packet{{Number: 5}})
	if !slices.Equal(s.queue, items[:2]) || !items[0].queued || !items[1].queued {
		t.Fatal("loss of a multi-frame packet requeued", s.queue)
	}
	pruneAcknowledged(s)
	if _, ok := s.sent[5]; !ok {
		t.Fatal("pruning dropped a packet with undelivered items")
	}
	// Detach from a ledger alone: the loss above queued the items too.
	for _, item := range items[:2] {
		item.queued = false
	}
	if got := detachItems(&numberSpace{sent: map[uint64]sentPacket{5: packet}}); !slices.Equal(got, items[:2]) {
		t.Fatal("detach of a multi-frame packet", got)
	}
	items[0].acked, items[1].acked = true, true
	s.sent = map[uint64]sentPacket{5: packet}
	pruneAcknowledged(s)
	if len(s.sent) != 0 {
		t.Fatal("pruning kept a delivered packet")
	}
}
