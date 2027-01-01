package transport

import (
	"errors"
	"fmt"
	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
	"net/netip"
	"testing"
	"time"
)

func TestMTUFallbackRequiresExpandedResponse(t *testing.T) {
	for _, id := range []uint64{0, 1} {
		c, peer := sendingPathPair(t, wire.Version2)
		a := c.multipath.paths[id].application
		a.budget.Validate()
		peer.multipath.paths[id].application.budget.Validate()
		a.validation.state = PathValidated
		a.mtuNeedsValidation = true
		now := time.Unix(101, 0)
		if err := c.queueFrameOnPath(id, wire.StreamFrame{StreamID: 0, Data: []byte("wait")}); err != nil {
			t.Fatal(err)
		}
		raw, err := c.nextPacketOnPath(id, now)
		if err != nil || len(raw) != 1200 || a.validation.state != PathValidating {
			t.Fatal("missing baseline challenge", len(raw), err)
		}
		if err := peer.handleMultipathPacket(raw, now); err != nil {
			t.Fatal(err)
		}
		// An ordinary ACK of the challenge does not prove its challenge token.
		now = now.Add(time.Millisecond)
		peer.multipath.paths[1-id].application.budget.Validate()
		ackNow(peer)
		ack, err := peer.nextPacketOnPathACK(1-id, id, now)
		if err != nil || ack == nil {
			t.Fatal(err)
		}
		if err := c.handleMultipathPacket(ack, now); err != nil {
			t.Fatal(err)
		}
		if !a.mtuNeedsValidation {
			t.Fatal("packet ACK replaced path-response proof")
		}
		if b, err := c.nextPacketOnPath(id, now); err != nil || b != nil {
			t.Fatal("data bypassed baseline validation", err)
		}
		now = now.Add(time.Millisecond)
		peer.multipath.paths[id].application.budget.Validate()
		response, err := peer.nextPacketOnPath(id, now)
		if err != nil || response == nil {
			t.Fatal(err)
		}
		if err := c.handleMultipathPacket(response, now); err != nil {
			t.Fatal(err)
		}
		if a.mtuNeedsValidation || a.validation.state != PathValidated {
			t.Fatal("matching response did not validate baseline")
		}
	}
}

func TestMTUFallbackBaselineFailureAbandonsPath(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	a := c.multipath.paths[1].application
	a.budget.Validate()
	a.validation.state = PathValidated
	a.mtuNeedsValidation = true
	if err := c.queueFrameOnPath(1, wire.StreamFrame{StreamID: 0, Data: []byte("survive")}); err != nil {
		t.Fatal(err)
	}
	item := a.space.queue[0]
	now := time.Unix(101, 0)
	b, err := c.nextPacketOnPath(1, now)
	if err != nil || len(b) != 1200 {
		t.Fatal(err)
	}
	// A link below the baseline drops the expanded challenge. Expiry follows
	// the existing path-failure policy and evacuates reliable data to path zero.
	if err := c.expireMultipathPaths(a.validation.expires); err != nil {
		t.Fatal(err)
	}
	if c.multipath.abandoned[1] == nil || !item.queued || item.acked {
		t.Fatal("failed baseline did not abandon and evacuate")
	}
	found := false
	for _, queued := range c.multipath.paths[0].application.space.queue {
		found = found || queued == item
	}
	if !found {
		t.Fatal("reliable data stranded")
	}
}

func TestMTUBaselineControlSlotAtFullQueue(t *testing.T) {
	c, peer := sendingPathPair(t, wire.Version1)
	a := c.multipath.paths[1].application
	a.validation.state = PathValidated
	a.mtuNeedsValidation = true
	c.queuedBytes = maxSendBytes
	peer.queuedBytes = maxSendBytes
	now := time.Unix(101, 0)
	// Starting via PTO must not need space for a queued PING or challenge.
	if err := c.queuePathProbe(1); err != nil {
		t.Fatal(err)
	}
	pending := a.mtuChallenge
	if pending == nil || c.queuedBytes != maxSendBytes || len(a.space.queue) != 0 {
		t.Fatal("unbounded/charged validation control")
	}
	if b, err := c.nextPacketOnPath(1, now); err != nil || b != nil || a.mtuChallenge != pending || a.space.nextPN != 0 || len(a.validation.probes) != 0 {
		t.Fatal("blocked challenge committed", err)
	}
	a.budget.Validate()
	peer.multipath.paths[1].application.budget.Validate()
	b, err := c.nextPacketOnPath(1, now)
	if err != nil || len(b) != 1200 || a.mtuChallenge != nil || len(a.validation.probes) != 1 || c.queuedBytes != maxSendBytes {
		t.Fatal("reserved challenge send", err)
	}
	// Drop the first challenge. A retry also uses the same bounded control slot.
	now = a.validation.next
	if err := c.expireValidationOnPath(1, now); err != nil {
		t.Fatal(err)
	}
	if a.mtuChallenge == nil || c.queuedBytes != maxSendBytes {
		t.Fatal("retry required queue credit")
	}
	b, err = c.nextPacketOnPath(1, now)
	if err != nil || len(b) != 1200 {
		t.Fatal("retry", err)
	}
	if err := peer.handleMultipathPacket(b, now); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3 && a.mtuNeedsValidation; i++ {
		now = now.Add(time.Millisecond)
		b, err = peer.nextPacketOnPath(1, now)
		if err != nil {
			t.Fatal(err)
		}
		if b != nil {
			if err := c.handleMultipathPacket(b, now); err != nil {
				t.Fatal(err)
			}
		}
	}
	if a.mtuNeedsValidation || a.mtuChallenge != nil || c.queuedBytes != maxSendBytes {
		t.Fatal("full-queue baseline completion failed")
	}
}

// With no other path answering, a fallback whose challenges are all lost keeps
// checking rather than end the connection, until the path carries them again
// or has brought only small packets for sizeCheckLimit. Silence is left to the
// idle timeout.
func TestMTUFallbackOutlastsFade(t *testing.T) {
	for _, silentPath := range []bool{false, true} {
		for _, link := range []string{"returns", "small packets only", "a small packet now and then", "silent"} {
			returns := link == "returns"
			t.Run(fmt.Sprintf("silentPath=%v/%s", silentPath, link), func(t *testing.T) {
				c, peer := sendingPathPair(t, wire.Version1)
				start := time.Unix(101, 0)
				if silentPath {
					_, _, start = silenced(t, c, silentPTOs)
				}
				a := c.multipath.paths[1].application
				a.sent.RTT.Smoothed, a.sent.RTT.Variation, a.sent.RTT.Sampled = 20*time.Millisecond, 0, true
				a.budget.Validate()
				peer.multipath.paths[1].application.budget.Validate()
				a.validation.state = PathValidated
				if !silentPath {
					if err := c.abandonFailedPath(0); err != nil {
						t.Fatal(err)
					}
				}
				a.mtuNeedsValidation = true
				now, last := start, start
				sent := 0
				if link == "silent" {
					a.heard = start.Add(-time.Second)
				}
				for now.Sub(start) < 3*time.Minute && c.multipath.abandonment(1) == nil && c.err == nil {
					b, err := c.nextPacketOnPath(1, now)
					if err != nil {
						t.Fatal(err)
					}
					if len(b) == 1200 {
						if gap := now.Sub(last); gap > maxSizeCheckInterval+10*time.Millisecond {
							t.Fatal("next challenge only after", gap)
						}
						last = now
						sent++
						if returns && now.Sub(start) > 10*time.Second {
							if err := peer.handleMultipathPacket(b, now); err != nil {
								t.Fatal(err)
							}
							response, err := peer.nextPacketOnPath(1, now)
							if err != nil || response == nil {
								t.Fatal("no response", err)
							}
							if err := c.handleMultipathPacket(response, now); err != nil {
								t.Fatal(err)
							}
							break
						}
					}
					now = now.Add(10 * time.Millisecond)
					if link == "returns" || link == "small packets only" || link == "a small packet now and then" && now.Sub(start)%(15*time.Second) == 0 {
						a.heard = now
					}
					if err := c.expireMultipathPaths(now); err != nil && returns {
						t.Fatal("gave up", now.Sub(start), err)
					}
				}
				if sent < 5 || sent > 80 {
					t.Fatal("challenges", sent)
				}
				if returns {
					if a.mtuNeedsValidation || a.validation.state != PathValidated {
						t.Fatal("the answer didn't restore the path")
					}
					return
				}
				gaveUp := c.err != nil || c.multipath.abandonment(1) != nil
				most := sizeCheckLimit + 3*maxSizeCheckInterval
				if link == "a small packet now and then" {
					most = 2 * time.Minute // one packet a round at most, and none in many
				}
				if after := now.Sub(start); gaveUp == (link == "silent") || gaveUp && (after < sizeCheckLimit || after > most) {
					t.Fatal("gave up", gaveUp, "after", after)
				}
			})
		}
	}
}

// A path answering beside it takes over from a fallback already renewed.
func TestMTUFallbackYieldsToAnsweringPath(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	a, other := c.multipath.paths[1].application, c.multipath.paths[0].application
	a.budget.Validate()
	a.validation.state = PathValidated
	a.mtuNeedsValidation = true
	_, _, now := silenced(t, c, silentPTOs)
	if _, err := c.nextPacketOnPath(1, now); err != nil {
		t.Fatal(err)
	}
	now = a.validation.expires
	if err := c.expireMultipathPaths(now); err != nil {
		t.Fatal(err)
	}
	if c.multipath.abandonment(1) != nil || a.validation.renewedAt.IsZero() {
		t.Fatal("not renewed")
	}
	// Even before the round's first challenge goes out.
	other.timer.Progress(recovery.Events{Acked: make([]recovery.Packet, 1)}, true)
	// At once, not when the round ends.
	if at := c.multipathPathsDeadline(); at.IsZero() || at.After(now) {
		t.Fatal("no wake for it", at.Sub(now))
	}
	if err := c.expireMultipathPaths(now.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if c.multipath.abandonment(1) == nil {
		t.Fatal("kept beside a path that answers")
	}
}

// The limit holds for a path that can no longer send its challenges.
func TestMTUFallbackLimitWithoutChallenges(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	a := c.multipath.paths[1].application
	a.sent.RTT.Smoothed, a.sent.RTT.Variation, a.sent.RTT.Sampled = 20*time.Millisecond, 0, true
	a.budget.Validate()
	a.validation.state = PathValidated
	if err := c.abandonFailedPath(0); err != nil {
		t.Fatal(err)
	}
	a.mtuNeedsValidation = true
	start := time.Unix(101, 0)
	if b, err := c.nextPacketOnPath(1, start); err != nil || len(b) != 1200 {
		t.Fatal("no challenge", err)
	}
	now, wakes := start, 0
	for ; c.err == nil && wakes < 100; wakes++ {
		if now = a.validation.expires; now.IsZero() {
			t.Fatal("nothing ends the check")
		}
		a.heard = now
		_ = c.expireMultipathPaths(now)
	}
	if after := now.Sub(start); c.err == nil || after < sizeCheckLimit || after > sizeCheckLimit+3*maxSizeCheckInterval {
		t.Fatal("gave up", c.err, "after", after, "and", wakes, "wakes")
	}
}

// A path other than zero can still move while its size is checked again, but
// not before it was ever proven.
func TestMTUFallbackAllowsMigration(t *testing.T) {
	for _, proven := range []bool{true, false} {
		t.Run(fmt.Sprintf("proven=%v", proven), func(t *testing.T) {
			f := newProvisionalFixture(t)
			if err := f.client.bindPreparedPath(1, f.old, f.local); err != nil {
				t.Fatal(err)
			}
			client := f.client.multipath.paths[1].application
			f.send(f.old, wire.PingFrame{})
			for c, app := range map[*Conn]*pathApplication{f.client: client, f.server: f.a} {
				*app.validation = pathValidation{state: PathUnchecked}
				if proven {
					app.validation.state = PathValidated
				}
				app.mtuNeedsValidation = true
				if err := c.validateMultipathPath(1); err != nil {
					t.Fatal(err)
				}
			}
			f.send(f.newer, wire.PingFrame{})
			if moved := f.a.network.remote == f.newer; moved != proven {
				t.Fatal("server followed the client's new port:", moved)
			}
			_, err := f.client.prepareClientMigration(1, netip.MustParseAddrPort("192.0.2.7:444"), netip.AddrPort{}, false, true, f.now)
			if proven && err != nil || !proven && !errors.Is(err, errPathInitiation) {
				t.Fatal("client's move:", err)
			}
		})
	}
}

// A round counts only if a packet came in during it, not as the one before
// ended.
func TestMTUFallbackQuietRoundNotCounted(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	a := c.multipath.paths[1].application
	a.sent.RTT.Smoothed, a.sent.RTT.Variation, a.sent.RTT.Sampled = 20*time.Millisecond, 0, true
	a.budget.Validate()
	a.validation.state = PathValidated
	if err := c.abandonFailedPath(0); err != nil {
		t.Fatal(err)
	}
	a.mtuNeedsValidation = true
	now := time.Unix(101, 0)
	send := func() {
		t.Helper()
		if b, err := c.nextPacketOnPath(1, now); err != nil || len(b) != 1200 {
			t.Fatal("no challenge", err)
		}
	}
	send()
	now = now.Add(time.Millisecond)
	a.heard = a.validation.expires // in the first round, as it ends
	for round := range 2 {
		since := a.validation.since
		now = a.validation.expires
		if err := c.expireMultipathPaths(now); err != nil {
			t.Fatal(err)
		}
		if counted := a.validation.since.Equal(since); counted != (round == 0) {
			t.Fatal("round", round, "counted:", counted)
		}
		if round == 0 {
			now = now.Add(time.Millisecond)
			send()
		}
	}
}

// A renewed round keeps to maxSizeCheckInterval even if the first, which waits
// for the peer's max_ack_delay, was slower.
func TestMTUFallbackSlowFirstRound(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	a := c.multipath.paths[1].application
	a.budget.Validate()
	a.validation.state = PathValidated
	if err := c.abandonFailedPath(0); err != nil {
		t.Fatal(err)
	}
	c.peerParams.MaxAckDelay = 4000
	a.mtuNeedsValidation = true
	if b, err := c.nextPacketOnPath(1, time.Unix(101, 0)); err != nil || len(b) != 1200 {
		t.Fatal("no challenge", err)
	}
	if a.validation.interval <= maxSizeCheckInterval {
		t.Fatal("first round isn't slow", a.validation.interval)
	}
	if err := c.expireMultipathPaths(a.validation.expires); err != nil {
		t.Fatal(err)
	}
	if v := a.validation; v.renewedAt.IsZero() || v.interval != maxSizeCheckInterval {
		t.Fatal("renewed with interval", v.interval)
	}
}

// Over a round trip longer than maxSizeCheckInterval's rounds, a renewed check
// still knows its challenge when the answer comes, also if the round trip only
// grew during the check.
func TestMTUFallbackLongRoundTrip(t *testing.T) {
	const rtt = 10 * time.Second
	for _, before := range []time.Duration{rtt, 50 * time.Millisecond} {
		t.Run(before.String(), func(t *testing.T) {
			c, _ := sendingPathPair(t, wire.Version1)
			a := c.multipath.paths[1].application
			a.sent.RTT.Smoothed, a.sent.RTT.Variation, a.sent.RTT.Sampled = before, 0, true
			a.budget.Validate()
			a.validation.state = PathValidated
			if err := c.abandonFailedPath(0); err != nil {
				t.Fatal(err)
			}
			a.mtuNeedsValidation = true
			type answer struct {
				token [8]byte
				due   time.Time
			}
			var answers []answer
			start := time.Unix(101, 0)
			for now := start; now.Sub(start) < 2*sizeCheckLimit; now = now.Add(50 * time.Millisecond) {
				if err := c.expireMultipathPaths(now); err != nil {
					t.Fatal("gave up after", now.Sub(start), err)
				}
				if now.Sub(start) >= sizeCheckLimit/2 {
					a.sent.RTT.Smoothed = rtt
				}
				// Each later challenge is answered, a round trip later.
				if b, err := c.nextPacketOnPath(1, now); err != nil {
					t.Fatal(err)
				} else if v := a.validation; len(b) == 1200 && !v.renewedAt.IsZero() && a.sent.RTT.Smoothed == rtt {
					answers = append(answers, answer{v.probes[len(v.probes)-1].token, now.Add(rtt)})
				}
				if v := a.validation; !v.renewedAt.IsZero() && v.interval > maxSizeCheckInterval {
					t.Fatal("challenges", v.interval, "apart")
				}
				if len(answers) == 0 || now.Before(answers[0].due) {
					continue
				}
				a.heard = now
				if err := c.handlePathResponseOnPath(1, wire.PathResponseFrame{Data: answers[0].token}, now); err != nil {
					t.Fatal(err)
				}
				answers = answers[1:]
				if a.validation.state == PathValidated && !a.mtuNeedsValidation {
					return
				}
			}
			t.Fatal("no answer ended the check")
		})
	}
}

// Packets on another path that is checked too don't use up a silent one's
// limit, but any others do: they put off the idle timeout, so nothing else
// would end the check.
func TestMTUFallbackLimitPerPath(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		checked, running, abandoned bool
	}{{"running", true, true, false}, {"not begun", true, false, false}, {"unchecked", false, false, false}, {"abandoned", true, true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := sendingPathPair(t, wire.Version1)
			one, other := c.multipath.paths[0].application, c.multipath.paths[1].application
			other.budget.Validate()
			other.validation.state = PathValidated
			other.mtuNeedsValidation = true
			_, _, now := silenced(t, c, silentPTOs) // or path zero would take over
			other.sent.RTT.Smoothed = 20 * time.Millisecond
			if b, err := c.nextPacketOnPath(1, now); err != nil || len(b) != 1200 {
				t.Fatal("no challenge", err)
			}
			one.mtuNeedsValidation = tc.checked
			if tc.running {
				if b, err := c.nextPacketOnPath(0, now); err != nil || len(b) != 1200 {
					t.Fatal("no challenge on path zero", err)
				}
			} else if tc.checked {
				if err := c.validateMultipathPath(0); err != nil {
					t.Fatal(err)
				}
			}
			if tc.abandoned {
				if err := c.abandonFailedPath(0); err != nil {
					t.Fatal(err)
				}
			}
			since := other.validation.since
			large, small := other.validation.probes[0], pathProbe{token: [8]byte{1}, sentAt: now}
			other.validation.probes = append(other.validation.probes, small)
			now = other.validation.expires
			c.heardOnPath(0, one, now.Add(-time.Millisecond))
			if err := c.expireValidationOnPath(1, now); err != nil {
				t.Fatal(err)
			}
			v := other.validation
			if v.renewedAt.IsZero() {
				t.Fatal("not renewed")
			}
			if _, ok := v.matchProbe(wire.PathResponseFrame{Data: small.token}, now); ok {
				t.Fatal("a former round's small challenge could restart the check")
			}
			v.expires = time.Time{} // no other challenge goes out
			limit := large.sentAt.Add(sizeCheckLimit)
			_, before := v.matchProbe(wire.PathResponseFrame{Data: large.token}, limit.Add(-1))
			if _, after := v.matchProbe(wire.PathResponseFrame{Data: large.token}, limit); !before || after {
				t.Fatal("former round's challenge answered before and at its limit:", before, after)
			}
			if counted := v.since.Equal(since); counted == (tc.running && !tc.abandoned) {
				t.Fatal("counted:", counted)
			}
		})
	}
}

// That holds too when both checks end at once, and the other path is given up
// first.
func TestMTUFallbackLimitPerPathTogether(t *testing.T) {
	c, _ := sendingPathPair(t, wire.Version1)
	now := time.Unix(101, 0)
	for id, state := range c.multipath.all() {
		a := state.application
		a.budget.Validate()
		a.validation.state = PathValidated
		a.mtuNeedsValidation = true
		if b, err := c.nextPacketOnPath(id, now); err != nil || len(b) != 1200 {
			t.Fatal("no challenge", err)
		}
	}
	one, other := c.multipath.paths[0].application, c.multipath.paths[1].application
	end := now.Add(sizeCheckLimit)
	for _, a := range []*pathApplication{one, other} {
		a.validation.renewedAt, a.validation.expires = end.Add(-time.Second), end
	}
	c.heardOnPath(0, one, end.Add(-time.Millisecond))
	if err := c.expireMultipathPaths(end); err != nil {
		t.Fatal(err)
	}
	if c.multipath.abandonment(0) == nil || c.multipath.abandonment(1) != nil {
		t.Fatal("gave up path zero:", c.multipath.abandonment(0) != nil, "and the silent one:", c.multipath.abandonment(1) != nil)
	}
}
