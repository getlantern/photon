package recovery

import (
	"testing"
	"time"
)

func TestPacerBurstAndRefill(t *testing.T) {
	var p Pacer
	now := time.Unix(100, 0)
	for i := 0; i < 10; i++ {
		if p.Delay(now, 12000, 100*time.Millisecond, 1200) != 0 {
			t.Fatal("initial burst blocked", i)
		}
		p.Sent(1200)
	}
	delay := p.Delay(now, 12000, 100*time.Millisecond, 1200)
	if delay < 8*time.Millisecond || delay > 8*time.Millisecond+time.Nanosecond {
		t.Fatal("wrong pacing rate", delay)
	}
	if d := p.Delay(now.Add(delay), 12000, 100*time.Millisecond, 1200); d != 0 {
		t.Fatal("refill not available", d)
	}
	p.Sent(1200)
	if d := p.Delay(now.Add(time.Hour), 12000, 100*time.Millisecond, 12000); d != 0 {
		t.Fatal(d)
	}
	p.Sent(12000)
	if d := p.Delay(now.Add(time.Hour), 12000, 100*time.Millisecond, 1); d == 0 {
		t.Fatal("idle time accumulated unbounded burst")
	}
}
func TestPacerProbeDebtAndClockRegression(t *testing.T) {
	var p Pacer
	now := time.Unix(100, 0)
	p.Delay(now, 2400, 100*time.Millisecond, 2400)
	p.Sent(2400)
	p.Sent(1200) // PTO bypass still debits pacing credit.
	if d := p.Delay(now, 2400, 100*time.Millisecond, 1200); d < 80*time.Millisecond {
		t.Fatal("probe debt ignored", d)
	}
	if d := p.Delay(now.Add(-time.Second), 2400, 100*time.Millisecond, 1200); d < 1080*time.Millisecond {
		t.Fatal("clock regression shortened deadline", d)
	}
	if d := p.Delay(now, 0, 0, 1200); d != maxDuration {
		t.Fatal("zero window", d)
	}
}

// rateController is a controller that sets its own pacing rate.
type rateController struct {
	*NewReno
	rate uint64
}

func (c rateController) PacingRate() uint64 { return c.rate }

// A controller's own pacing rate replaces the window-derived one, with bursts
// of its send quantum; with no rate set, pacing follows the window.
func TestPacerUsesControllerRate(t *testing.T) {
	now := time.Unix(100, 0)
	reno, _ := NewCongestion(1200)
	// 1.2 MB/s: the send quantum is 1 ms, 1200 bytes, raised to two packets
	// of 1200 bytes.
	c := rateController{NewReno: reno, rate: 1_200_000}
	var p Pacer
	if d := p.DelayFor(now, c, 100*time.Millisecond, 1200); d != 0 {
		t.Fatal("first packet delayed", d)
	}
	p.Sent(1200)
	p.Sent(1200)
	p.Sent(1200)
	// The bucket held 2400 bytes; 3600 sent leaves it 1200 short, plus 1200
	// for the next packet: 2400 bytes at 1.2 MB/s.
	if d := p.DelayFor(now, c, 100*time.Millisecond, 1200); d < 2*time.Millisecond || d > 2001*time.Microsecond {
		t.Fatal("paced delay", d, "want 2ms")
	}
	var window Pacer
	c.rate = 0
	if d, want := window.DelayFor(now, c, 100*time.Millisecond, 1200), window.Delay(now, reno.Window(), 100*time.Millisecond, 1200); d != want {
		t.Fatal("rate 0 paced", d, "want the window-derived", want)
	}
}

// A packet larger than the burst still goes once its delay has passed: it
// needs only a full bucket, rather than waiting forever for tokens the
// bucket can't hold.
func TestPacerSendsPacketLargerThanBurst(t *testing.T) {
	now := time.Unix(100, 0)
	reno, _ := NewCongestion(1200)
	// 36 KB/s: the burst is 1 ms of that, raised to 2400 bytes.
	c := rateController{NewReno: reno, rate: 36_000}
	var p Pacer
	if d := p.DelayFor(now, c, time.Second, 1200); d != 0 {
		t.Fatal("first packet delayed", d)
	}
	p.Sent(1200)
	d := p.DelayFor(now, c, time.Second, 3000)
	if d <= 0 {
		t.Fatal("3000 bytes sent from a 1200-byte balance")
	}
	if d := p.DelayFor(now.Add(d), c, time.Second, 3000); d != 0 {
		t.Fatal("3000-byte packet still blocked after its delay:", d)
	}
}

// Checks for smaller packets that aren't sent don't consume the tokens a
// large packet is waiting for.
func TestPacerLargePacketSurvivesSmallChecks(t *testing.T) {
	now := time.Unix(100, 0)
	reno, _ := NewCongestion(1200)
	c := rateController{NewReno: reno, rate: 36_000}
	var p Pacer
	p.DelayFor(now, c, time.Second, 1200)
	p.Sent(2400)
	for i := 0; i < 100; i++ {
		now = now.Add(20 * time.Millisecond)
		p.DelayFor(now, c, time.Second, 1200)
		if p.DelayFor(now, c, time.Second, 3000) == 0 {
			return
		}
	}
	t.Fatal("3000-byte packet starved by checks for 1200-byte ones")
}

// A large packet checked and never sent leaves no trace: later small
// packets still burst only as the rate allows.
func TestPacerUnsentLargePacketKeepsBurst(t *testing.T) {
	now := time.Unix(100, 0)
	reno, _ := NewCongestion(1200)
	c := rateController{NewReno: reno, rate: 36_000}
	var p Pacer
	p.DelayFor(now, c, time.Second, 9000)
	now = now.Add(time.Second)
	sent := 0
	for p.DelayFor(now, c, time.Second, 1200) == 0 {
		p.Sent(1200)
		sent++
	}
	if sent != 2 {
		t.Fatal("burst of", sent, "packets after an unsent 9000-byte check, want 2")
	}
}

// A pacer with no window has no rate, so it never sends.
func TestPacerZeroWindowNeverSends(t *testing.T) {
	var p Pacer
	if d := p.Delay(time.Unix(100, 0), 0, 100*time.Millisecond, 1200); d != maxDuration {
		t.Fatal("zero window delay", d, "want never")
	}
}

// Timers fire late, commonly by a millisecond on Linux. The time a packet
// waited still earns credit, so the pacer holds its rate; with credit for the
// bucket alone it held 12 Mbit/s of 20 and 20 of 30.
func TestPacerHoldsRateWithLateTimers(t *testing.T) {
	const d = 2 * time.Second
	start := time.Unix(100, 0)
	for _, late := range []time.Duration{0, 100 * time.Microsecond, time.Millisecond, 1500 * time.Microsecond, maxPacerLateness} {
		for n, mbit := range []uint64{1, 5, 8, 10, 12, 20, 30, 50, 100, 500, 1, 5, 8, 10, 12, 20, 30, 50, 100, 500} {
			size := 1200
			if n >= 10 {
				size = 1452
			}
			reno, _ := NewCongestion(uint64(size))
			c := rateController{NewReno: reno, rate: mbit * 1e6 / 8}
			var p Pacer
			sent := 0
			for now := start; now.Before(start.Add(d)); {
				if wait := p.DelayFor(now, c, 50*time.Millisecond, size); wait > 0 {
					now = now.Add(wait + late)
					continue
				}
				p.Sent(size)
				sent += size
				now = now.Add(time.Microsecond) // sending takes time too
			}
			if got := float64(sent*8) / d.Seconds() / 1e6; got < 0.97*float64(mbit) || got > 1.03*float64(mbit) {
				t.Errorf("%d Mbit/s, %d-byte packets, timers %v late: sent %.1f", mbit, size, late, got)
			}
		}
	}
}

// A packet that waited, and then wasn't sent for long, as when the window
// closed, leaves credit for it and maxPacerLateness at most, and an idle time without
// a wait for the bucket alone.
func TestPacerBoundsCreditAfterWait(t *testing.T) {
	reno, _ := NewCongestion(1200)
	c := rateController{NewReno: reno, rate: 12_000_000} // 12 kB a millisecond
	burst := func(p *Pacer, now time.Time) (n int) {
		for p.DelayFor(now, c, 50*time.Millisecond, 1200) == 0 {
			p.Sent(1200)
			n++
		}
		return n
	}
	var p Pacer
	now := time.Unix(100, 0)
	if n := burst(&p, now); n != 10 {
		t.Fatal("first burst", n, "packets, want the bucket's 10")
	}
	if n, want := burst(&p, now.Add(time.Hour)), 1+int(10*maxPacerLateness/time.Millisecond); n != want {
		t.Fatal("after a wait", n, "packets, want", want)
	}
	p = Pacer{}
	burst(&p, now)
	now = now.Add(2 * time.Millisecond)
	if p.DelayFor(now, c, 50*time.Millisecond, 1200) != 0 {
		t.Fatal("packet delayed after its wait")
	}
	p.Sent(1200)
	if n := burst(&p, now.Add(time.Hour)); n != 10 {
		t.Fatal("after idling with a late burst's credit left", n, "packets, want 10")
	}
	p = Pacer{}
	if p.DelayFor(now, c, 50*time.Millisecond, 1200) != 0 {
		t.Fatal("first packet delayed")
	}
	p.Sent(1200)
	if n := burst(&p, now.Add(time.Hour)); n != 10 {
		t.Fatal("after idling without a wait", n, "packets, want 10")
	}
}

// Credit earned at a higher rate doesn't outlast it. BBR paces at some
// 850 Mbit/s until its first RTT sample, and what that earned would otherwise
// send the rest of the first window at once.
func TestPacerRateCutDropsCredit(t *testing.T) {
	reno, _ := NewCongestion(1200)
	c := rateController{NewReno: reno, rate: 106_000_000}
	now := time.Unix(100, 0)
	for _, later := range []time.Duration{0, time.Millisecond, time.Hour} {
		var p Pacer
		if p.DelayFor(now, c, 0, 1200) != 0 {
			t.Fatal("first packet delayed")
		}
		p.Sent(1200)
		slow := c
		slow.rate = 1_000_000
		n := 0
		for p.DelayFor(now.Add(later), slow, 100*time.Millisecond, 1200) == 0 {
			p.Sent(1200)
			n++
		}
		if n != 2 {
			t.Errorf("%v after the cut: %d packets at once, want the bucket's 2", later, n)
		}
	}
}

// However fast the rate, a late timer sends at most two buckets at once.
func TestPacerBoundsLateBurst(t *testing.T) {
	now := time.Unix(100, 0)
	reno, _ := NewCongestion(1200)
	fast := rateController{NewReno: reno, rate: 1_250_000_000}
	for name, tc := range map[string]struct {
		delay  func(*Pacer, time.Time) time.Duration
		bucket int
	}{
		"controller's rate": {func(p *Pacer, at time.Time) time.Duration { return p.DelayFor(at, fast, 20*time.Millisecond, 1200) }, 64 * 1024},
		"window":            {func(p *Pacer, at time.Time) time.Duration { return p.Delay(at, 1<<20, 20*time.Millisecond, 1200) }, 12000},
	} {
		var p Pacer
		for tc.delay(&p, now) == 0 {
			p.Sent(1200)
		}
		sent := 0
		for tc.delay(&p, now.Add(time.Second)) == 0 {
			p.Sent(1200)
			sent += 1200
		}
		if most := 2*tc.bucket + 1200; sent <= tc.bucket || sent > most {
			t.Errorf("%s: %d bytes at once, want over %d and at most %d", name, sent, tc.bucket, most)
		}
	}
}

// A window that closes stops the pacer whatever credit it holds.
func TestPacerZeroWindowDropsCredit(t *testing.T) {
	now := time.Unix(100, 0)
	for _, later := range []time.Duration{0, time.Millisecond, time.Hour} {
		var p Pacer
		if p.Delay(now, 12000, 50*time.Millisecond, 1200) != 0 {
			t.Fatal("first packet delayed")
		}
		if d := p.Delay(now.Add(later), 0, 50*time.Millisecond, 1200); d != maxDuration {
			t.Errorf("window closed %v later: delay %v, want never", later, d)
		}
	}
}

// A check for a smaller packet, before the one that waited is sent, doesn't
// take away what that one's wait earned.
func TestPacerSmallerCheckKeepsCredit(t *testing.T) {
	const late = maxPacerLateness
	reno, _ := NewCongestion(1200)
	c := rateController{NewReno: reno, rate: 6e6 / 8}
	delay := func(p *Pacer, now time.Time, size int) time.Duration {
		return p.DelayFor(now, c, 50*time.Millisecond, size)
	}
	var p Pacer
	now := time.Unix(100, 0)
	delay(&p, now, 1452)
	p.Sent(2400) // the whole bucket
	wait := delay(&p, now, 1452)
	if wait == 0 {
		t.Fatal("no wait")
	}
	now = now.Add(wait + late)
	for n := range 2 {
		if delay(&p, now, 1400) != 0 || delay(&p, now, 1452) != 0 {
			t.Fatal("packet", n, "has to wait")
		}
		p.Sent(1452)
	}
	// That was for the packet that waited, not for later ones.
	if p.waited != 0 {
		t.Fatal("still counts", p.waited)
	}
}
