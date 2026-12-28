package transport

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// A connection whose only network goes away outlasts it, whichever way its
// packets are written: they count as lost, and go again once the timer fires.
// When a write fails for another reason, it ends.
func TestConnectionOutlastsItsNetwork(t *testing.T) {
	writers := map[string]func(*testing.T, *Conn, *ServerEndpoint, error, time.Time){
		"single": func(t *testing.T, _ *Conn, e *ServerEndpoint, cause error, now time.Time) {
			out, err := e.NextDatagram(now)
			if err != nil || out == nil {
				t.Fatal("no packet", err)
			}
			e.HandleWriteError(out, cause, now)
		},
		"batch": func(t *testing.T, _ *Conn, e *ServerEndpoint, cause error, now time.Time) {
			first, batch, packets := openBatch(t, e, 4, now)
			if e.writeBatch(&fakeBatchWriter{segmented: []error{cause}}, first, batch, len(first.Data), packets, now) {
				t.Fatal("write reported as made")
			}
		},
		"unsegmented batch": func(t *testing.T, _ *Conn, e *ServerEndpoint, cause error, now time.Time) {
			if !gsoUnsupportedError(syscall.EIO) {
				t.Skip("not this platform's error")
			}
			first, batch, packets := openBatch(t, e, 4, now)
			if e.writeBatch(&fakeBatchWriter{segmented: []error{syscall.EIO}, datagram: []error{nil, cause}}, first, batch, len(first.Data), packets, now) {
				t.Fatal("write reported as made")
			}
		},
		"queued": func(t *testing.T, c *Conn, e *ServerEndpoint, cause error, now time.Time) {
			pipelineTestServer(e).settleWrite(writeCompletion{entry: queuedBatch(t, c, e, now), err: cause, final: true}, now)
			c.queuedWrites--
		},
		"queued, partly sent": func(t *testing.T, c *Conn, e *ServerEndpoint, cause error, now time.Time) {
			pipelineTestServer(e).settleWrite(writeCompletion{entry: queuedBatch(t, c, e, now), err: cause, partial: true, final: true}, now)
			c.queuedWrites--
		},
	}
	gone := &net.OpError{Op: "write", Err: os.NewSyscallError("sendmsg", errNetworkGone)}
	for name, write := range writers {
		for _, owned := range []bool{false, true} {
			for _, tc := range []struct {
				name  string
				cause error
				kept  bool
			}{
				{name: "gone", cause: gone, kept: true},
				{name: "refused", cause: syscall.EPERM},
			} {
				t.Run(fmt.Sprintf("%s/owned=%t/%s", name, owned, tc.name), func(t *testing.T) {
					c, _, e := batchTestPair(t, wire.Version1, owned)
					openWindow(c)
					id, err := c.OpenStream(false)
					if err != nil {
						t.Fatal(err)
					}
					writeQueued(t, c, id, bytes.Repeat([]byte{7}, 3*1400), true)
					now := time.Unix(101, 0)
					write(t, c, e, tc.cause, now)
					if c.closed == tc.kept {
						t.Fatal("closed:", c.closed)
					}
					if !tc.kept {
						return
					}
					if !c.idle.restarted || !c.idle.last.Equal(now) {
						t.Fatal("no full idle timeout left to find another network")
					}
					_, sent := batchSpace(c)
					if sent.BytesInFlight == 0 {
						t.Fatal("the packets left flight without a loss")
					}
					for {
						out, err := e.NextDatagram(now)
						if err != nil {
							t.Fatal(err)
						}
						if out == nil {
							break
						}
					}
					due := e.Deadline()
					if due.IsZero() || due.Sub(now) > 5*time.Second {
						t.Fatal("no timer to send again:", due.Sub(now))
					}
					if err := e.HandleTimeout(due); err != nil {
						t.Fatal(err)
					}
					if out, err := e.NextDatagram(due); err != nil || out == nil || c.closed {
						t.Fatal("nothing sent again:", err)
					}
				})
			}
		}
	}
}

// Before the handshake is confirmed the connection ends, so a dial with no
// network fails at once.
func TestUnconfirmedConnectionEndsWithItsNetwork(t *testing.T) {
	for _, confirmed := range []bool{false, true} {
		c, _, e := batchTestPair(t, wire.Version1)
		if err := c.enqueue(applicationSpace, wire.PingFrame{}, 0); err != nil {
			t.Fatal(err)
		}
		now := time.Unix(101, 0)
		out, err := e.NextDatagram(now)
		if err != nil || out == nil {
			t.Fatal("no packet", err)
		}
		c.confirmed = confirmed
		e.HandleWriteError(out, errNetworkGone, now)
		if c.closed == confirmed {
			t.Fatal("confirmed", confirmed, "closed", c.closed)
		}
	}
}

// Through an outage a connection sends often enough to resume soon after it.
func TestProbesThroughAnOutage(t *testing.T) {
	for _, owned := range []bool{false, true} {
		t.Run(fmt.Sprintf("owned=%t", owned), func(t *testing.T) {
			c, _, e := batchTestPair(t, wire.Version1, owned)
			openWindow(c)
			start := time.Unix(101, 0)
			c.receivedIdleActivity(start)
			if err := c.enqueue(applicationSpace, wire.PingFrame{}, 0); err != nil {
				t.Fatal(err)
			}
			now, last := start, start
			for now.Sub(start) < 28*time.Second {
				for {
					out, err := e.NextDatagram(now)
					if err != nil {
						t.Fatal(err)
					}
					if out == nil {
						break
					}
					last = now
				}
				due := e.Deadline()
				if due.IsZero() || !due.After(now) || due.Sub(last) > 4*time.Second {
					t.Fatal("next packet in", due.Sub(last))
				}
				now = due
				if err := e.HandleTimeout(now); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// A connection with one path also keeps ledger room for probes that back off.
func TestHeldPTOsLeaveLedgerRoom(t *testing.T) {
	c, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, c, server, false, false)
	if !c.confirmed || c.multipath != nil {
		t.Fatal("want a confirmed connection on the base path")
	}
	now := time.Unix(200, 0)
	ledger, err := recovery.NewSent(maxSentPackets + probeHeadroom)
	if err != nil {
		t.Fatal(err)
	}
	c.recovery = ledger
	next := uint64(0)
	send := func() {
		if err := c.recovery.OnSent(recovery.Application, recovery.Packet{Number: next, SentAt: now, Bytes: 50, AckEliciting: true, InFlight: true}); err != nil {
			t.Fatal(err)
		}
		next++
	}
	c.recovery.RTT.Smoothed, c.recovery.RTT.Variation, c.recovery.RTT.Sampled = 50*time.Millisecond, 0, true
	c.lastSentAt = now
	send()
	for range 10 {
		c.armTimer(now)
		if _, due := c.timer.Expire(c.recovery, c.timer.Deadline()); !due {
			t.Fatal("no PTO")
		}
	}
	c.armTimer(now)
	held := c.timer.Deadline().Sub(now)
	for c.recovery.Outstanding(recovery.Application) < maxSentPackets+probeHeadroom/2 {
		send()
	}
	c.armTimer(now)
	if full := c.timer.Deadline().Sub(now); held > 4*time.Second || full <= held {
		t.Fatal("next probe in", held, "with room, and", full, "without")
	}
}
