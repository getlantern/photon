package transport

import (
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

func TestMultipathACKOnSurvivingPath(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		client, server := sendingPathPair(t, v)
		now := time.Unix(101, 0)
		server.multipath.paths[1].application.budget.Validate()
		if err := server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
			t.Fatal(err)
		}
		raw, err := server.nextPacketOnPath(1, now)
		if err != nil || raw == nil {
			t.Fatal(err)
		}
		if err := client.handleMultipathPacket(raw, now); err != nil {
			t.Fatal(err)
		}
		client.multipath.beginAbandon(1)
		ackNow(client)
		before := client.spaces[applicationSpace].nextPN
		id, ack, err := client.nextMultipathPacket(now.Add(time.Millisecond))
		if err != nil || id != 0 || ack == nil {
			t.Fatal("ACK did not use surviving path", id, err)
		}
		if client.spaces[applicationSpace].nextPN != before+1 || client.multipath.paths[1].application.space.nextPN != 0 {
			t.Fatal("ACK consumed source receive path's sending PN")
		}
		if client.multipath.paths[1].application.space.ackPending {
			t.Fatal("ACK source stayed pending after send")
		}
		if err := server.handleMultipathPacket(ack, now.Add(2*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		if server.multipath.paths[1].application.sent.BytesInFlight != 0 {
			t.Fatal("cross-path ACK did not acknowledge original packet")
		}
	}
}

func TestMultipathACKFallbackPreservesPending(t *testing.T) {
	client, _ := sendingPathPair(t, wire.Version1)
	now := time.Unix(101, 0)
	source := client.multipath.paths[1].application
	source.space.received.Record(0, now)
	source.space.ackPending = true
	// Both paths lack credit. A blocked attempt cannot consume an ACK or PN.
	client.budget = Amplification{}
	before := client.spaces[applicationSpace].nextPN
	if _, b, err := client.nextMultipathPacket(now); err != nil || b != nil {
		t.Fatal("sent without credit", err)
	}
	if !source.space.ackPending || source.space.nextPN != 0 || client.spaces[applicationSpace].nextPN != before {
		t.Fatal("blocked ACK committed")
	}
	client.budget.Validate()
	id, b, err := client.nextMultipathPacket(now)
	if err != nil || id != 0 || b == nil || source.space.ackPending {
		t.Fatal("ACK fallback", id, err)
	}
}

func TestMultipathSchedulerPreferences(t *testing.T) {
	// first is the path that sends the first of the queued STREAM data, with
	// path 0's RTT at rtt0 and path 1's at 50 ms.
	first := func(rtt0 time.Duration, backup0 bool) uint64 {
		t.Helper()
		client, _ := sendingPathPair(t, wire.Version1)
		secondary := client.multipath.paths[1].application
		secondary.validation.state = PathValidated
		secondary.budget.Validate()
		client.multipath.paths[0].application.sent.RTT.Smoothed = rtt0
		client.multipath.paths[0].application.sent.RTT.Sampled = true
		secondary.sent.RTT.Smoothed = 50 * time.Millisecond
		secondary.sent.RTT.Sampled = true
		client.multipath.paths[0].backup = backup0
		for i, id := range []uint64{0, 1} {
			if err := client.queueFrameOnPath(id, wire.StreamFrame{StreamID: 0, Offset: uint64(4 * i), Data: []byte("data")}); err != nil {
				t.Fatal(err)
			}
		}
		id, b, err := client.nextMultipathPacket(time.Unix(101, 0))
		if err != nil || b == nil {
			t.Fatal(err)
		}
		return id
	}
	if id := first(100*time.Millisecond, false); id != 1 {
		t.Fatal("slower path sent first", id)
	}
	if id := first(10*time.Millisecond, false); id != 0 {
		t.Fatal("slower path sent first", id)
	}
	if id := first(10*time.Millisecond, true); id != 1 {
		t.Fatal("faster backup preferred over available", id)
	}
}

func TestIdleMultipathSchedulerAllocations(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	for _, state := range c.multipath.paths {
		state.application.space.ackPending = false
		state.application.space.queue = nil
	}
	now := time.Unix(101, 0)
	allocations := testing.AllocsPerRun(100, func() {
		if _, b, err := c.nextMultipathPacket(now); err != nil || b != nil {
			t.Fatalf("idle scheduler produced output: %v", err)
		}
	})
	if allocations != 0 {
		t.Fatalf("idle scheduler allocated %g objects", allocations)
	}
}

// A delayed ACK owed on a nonzero path wakes the owner through
// RecoveryDeadline, is not sent early, and once due leaves as a PATH_ACK on a
// surviving path after its own path is abandoned.
func TestMultipathDelayedACKOnSurvivingPath(t *testing.T) {
	for _, v := range []wire.Version{wire.Version1, wire.Version2} {
		client, server := sendingPathPair(t, v)
		now := time.Unix(101, 0)
		server.multipath.paths[1].application.budget.Validate()
		if err := server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
			t.Fatal(err)
		}
		raw, err := server.nextPacketOnPath(1, now)
		if err != nil || raw == nil {
			t.Fatal(err)
		}
		if err := client.handleMultipathPacket(raw, now); err != nil {
			t.Fatal(err)
		}
		due := now.Add(client.ackDelay())
		if got := client.multipath.paths[1].application.space.ackDueAt; !got.Equal(due) {
			t.Fatal("path 1 ACK deadline", got, "want", due)
		}
		if got := client.RecoveryDeadline(); got.IsZero() || got.After(due) {
			t.Fatal("RecoveryDeadline misses path 1's delayed ACK", got, "want by", due)
		}
		if id, early, err := client.nextMultipathPacket(now); err != nil || early != nil {
			t.Fatal("ACK sent before its deadline", id, err)
		}
		client.multipath.beginAbandon(1)
		if err := client.HandleTimeout(due); err != nil {
			t.Fatal(err)
		}
		id, ack, err := client.nextMultipathPacket(due)
		if err != nil || id != 0 || ack == nil {
			t.Fatal("delayed ACK did not use surviving path", id, err)
		}
		if err := server.handleMultipathPacket(ack, due); err != nil {
			t.Fatal(err)
		}
		if server.multipath.paths[1].application.sent.BytesInFlight != 0 {
			t.Fatal("delayed cross-path ACK did not acknowledge the original packet")
		}
	}
}

// A slower path's control frames and recovery probes go out before a faster
// path's data, which would otherwise keep them waiting while it stays busy.
func TestSlowerPathUrgentOutputNotStarved(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, c *Conn, slow, fast *pathApplication)
		first uint64 // the path that must send first
	}{
		{"control", func(t *testing.T, c *Conn, slow, fast *pathApplication) {
			queueOn(t, c, 0, wire.MaxDataFrame{Maximum: 1 << 20})
		}, 0},
		{"probe", func(t *testing.T, c *Conn, slow, fast *pathApplication) {
			// A PTO probe that resends STREAM data, as the loss timer
			// queues and marks it.
			queueOn(t, c, 0, wire.StreamFrame{StreamID: 4, Data: []byte("probe")})
			if err := c.queuePathProbe(0); err != nil {
				t.Fatal("probe", err)
			}
			slow.probePending = true
		}, 0},
		{"control-behind-data", func(t *testing.T, c *Conn, slow, fast *pathApplication) {
			queueOn(t, c, 0, wire.StreamFrame{StreamID: 4, Data: make([]byte, 3000)})
			queueOn(t, c, 0, wire.MaxDataFrame{Maximum: 1 << 20})
		}, 0},
		{"mtu-validation", func(t *testing.T, c *Conn, slow, fast *pathApplication) {
			slow.mtuChallenge = &wire.PathChallengeFrame{Data: [8]byte{1}}
		}, 0},
		{"blocked-advertisement", func(t *testing.T, c *Conn, slow, fast *pathApplication) {
			c.forwardingBlocked = true
			queueOn(t, c, 0, wire.StreamFrame{StreamID: 4, Data: []byte("slowdata")})
			queueOn(t, c, 0, wire.PathNewConnectionIDFrame{PathID: 0, NewConnectionIDFrame: wire.NewConnectionIDFrame{Sequence: 9, ConnectionID: []byte{9, 9, 9, 9}}})
		}, 1},
		{"fastest-is-backup", func(t *testing.T, c *Conn, slow, fast *pathApplication) {
			c.multipath.paths[1].backup = true
			queueOn(t, c, 0, wire.StreamFrame{StreamID: 4, Data: []byte("slowdata")})
			queueOn(t, c, 1, wire.MaxDataFrame{Maximum: 1 << 20})
		}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := sendingPathPair(t, wire.Version1)
			now := time.Unix(101, 0)
			slow, fast := client.multipath.paths[0].application, client.multipath.paths[1].application
			fast.validation.state = PathValidated
			fast.budget.Validate()
			slow.sent.RTT.Smoothed, fast.sent.RTT.Smoothed = 100*time.Millisecond, 10*time.Millisecond
			slow.sent.RTT.Sampled, fast.sent.RTT.Sampled = true, true
			for i := 0; i < 4; i++ {
				queueOn(t, client, 1, wire.StreamFrame{StreamID: 0, Offset: uint64(8 * i), Data: []byte("fastdata")})
			}
			tc.setup(t, client, slow, fast)
			id, b, err := client.nextMultipathPacket(now)
			if err != nil || b == nil || id != tc.first {
				t.Fatal("urgent output waited: first packet on", id, err)
			}
			for _, app := range []*pathApplication{slow, fast} {
				for _, item := range app.space.queue {
					switch item.frame.(type) {
					case wire.MaxDataFrame:
						if !item.acked && !item.transmitted {
							t.Fatal("MAX_DATA still queued after the first packet")
						}
					}
				}
			}
			if tc.first == 0 {
				if id, b, err = client.nextMultipathPacket(now); err != nil || b == nil || id != 1 {
					t.Fatal("fast path data", id, err)
				}
			}
		})
	}
}

func queueOn(t *testing.T, c *Conn, id uint64, f wire.Frame) {
	t.Helper()
	if err := c.queueFrameOnPath(id, f); err != nil {
		t.Fatal(err)
	}
}
