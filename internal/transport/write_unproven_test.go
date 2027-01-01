package transport

import (
	"bytes"
	"net"
	"net/netip"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/wire"
)

// Anyone who sees a peer's packet can copy it from an address the server can't
// send to. The failed write there ends the move, not the path or connection.
func TestWriteFailureOnUnprovenAddress(t *testing.T) {
	type fixture struct {
		*provisionalFixture
		e *ServerEndpoint
	}
	setup := func(t *testing.T) fixture {
		f := newProvisionalFixture(t)
		r, err := NewRouter(len(f.server.config.LocalCID), 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Add(f.server, f.old); err != nil {
			t.Fatal(err)
		}
		e := &ServerEndpoint{router: r, conns: []*Conn{f.server}, local: f.local, locals: map[netip.AddrPort]bool{f.local: true}, networks: map[*Conn]*networkOwner{f.server: {conn: f.server, primary: pathTuple{f.local, f.old}, activationChecked: true}}, accepts: newAcceptQueue(0), announced: make(map[*Conn]bool)}
		if _, err := f.server.multipath.beginAbandon(0); err != nil { // path 1 is the only one
			t.Fatal(err)
		}
		f.send(f.old, wire.PingFrame{})
		return fixture{f, e}
	}
	fail := func(f fixture, remote netip.AddrPort, err error) {
		f.e.HandleWriteError(&Outbound{Conn: f.server, Local: f.local, Peer: remote, Data: make([]byte, 100)}, err, f.now)
	}
	failPacket := func(f fixture, remote netip.AddrPort, id, number uint64) {
		f.e.HandleWriteError(&Outbound{Conn: f.server, Local: f.local, Peer: remote, Data: make([]byte, 100), pathID: id, number: number, pathPacket: true}, syscall.EPERM, f.now)
	}
	kept := func(t *testing.T, f fixture) {
		t.Helper()
		if f.server.closed || len(f.e.conns) != 1 || f.server.multipath.abandoned[1] != nil {
			t.Fatal("cost the connection or its path")
		}
		if f.a.network.remote != f.old || !f.a.budget.Validated() || f.a.migration.provisional != nil {
			t.Fatal("not sending to the validated address", f.a.network.remote)
		}
	}
	for _, addr := range []string{"192.0.2.1:445", "198.51.100.1:444"} {
		for _, cause := range []error{errNetworkGone, syscall.EPERM, syscall.EACCES, syscall.EINVAL} {
			t.Run("move/"+addr+"/"+cause.Error(), func(t *testing.T) {
				f := setup(t)
				f.server.config.allowIPMigration = true
				moved := netip.MustParseAddrPort(addr)
				challenge := wire.PathChallengeFrame{Data: [8]byte{1}}
				f.send(moved, wire.PingFrame{}, challenge)
				if f.a.network.remote != moved {
					t.Fatal("not sending to the new address")
				}
				fail(f, moved, cause)
				kept(t, f)
				if f.a.migration.candidate != nil || len(f.a.migration.responders) != 0 {
					t.Fatal("still sending to the address")
				}
				// Another write there was under way.
				fail(f, moved, cause)
				kept(t, f)
				// A newer packet from there is a new move, which can complete.
				f.now = f.now.Add(f.server.migrationPTO(f.a) * 4)
				f.send(moved, wire.PingFrame{})
				if f.a.network.remote != moved {
					t.Fatal("a later move refused")
				}
			})
		}
	}
	t.Run("close/before-probe", func(t *testing.T) {
		// Closing before the first probe is written: both addresses are told.
		f := setup(t)
		f.server.config.allowIPMigration = true
		moved := netip.MustParseAddrPort("198.51.100.1:444")
		f.send(moved, wire.PingFrame{})
		if err := f.server.CloseWithError(1, "bye", f.now); err != nil {
			t.Fatal(err)
		}
		told := map[netip.AddrPort]int{}
		for range 4 {
			_, tuple, raw, err := f.server.nextBoundMultipathPacket(f.now)
			if err != nil {
				t.Fatal(err)
			}
			if raw != nil {
				told[tuple.remote]++
			}
		}
		if len(told) != 2 || told[f.old] != 1 || told[moved] != 1 {
			t.Fatal("closes sent", told)
		}
	})
	t.Run("fresh-cid", func(t *testing.T) {
		f := setup(t)
		candidate, home := f.freshProvisional()
		seq := candidate.peerSequence
		f.sendProvisional()
		fail(f, f.newer, syscall.EPERM)
		kept(t, f)
		peers := f.server.multipath.paths[1].peer
		if got, _ := f.server.multipath.paths[1].sendingID(); got != home {
			t.Fatal("not back on the established CID")
		}
		if _, _, err := f.server.nextMigrationProbe(1, f.now); err != nil {
			t.Fatal(err)
		}
		if _, held := peers.active[seq]; held {
			t.Fatal("the move's CID not retired")
		}
	})
	t.Run("responder", func(t *testing.T) {
		f := setup(t)
		f.server.config.allowFreshCIDMigration = true
		f.send(f.newer, wire.PingFrame{})
		probed := netip.MustParseAddrPort("192.0.2.1:446")
		f.send(probed, wire.PathChallengeFrame{Data: [8]byte{2}})
		if len(f.a.migration.responders) != 1 {
			t.Fatal("no responder")
		}
		candidate := f.a.migration.candidate
		fail(f, probed, syscall.EPERM)
		if f.server.closed || len(f.a.migration.responders) != 0 || f.a.migration.candidate != candidate || f.a.network.remote != f.newer {
			t.Fatal("want the responder alone dropped")
		}
	})
	t.Run("validated", func(t *testing.T) {
		// Also while sending to a new address: the validated one is the
		// only address known to be the peer's.
		for _, moving := range []bool{false, true} {
			f := setup(t)
			if moving {
				f.send(f.newer, wire.PingFrame{})
			}
			fail(f, f.old, errNetworkGone) // which may return
			if f.server.closed {
				t.Fatal("ended with its network; moving:", moving)
			}
			fail(f, f.old, syscall.EPERM)
			if !f.server.closed {
				t.Fatal("kept without a usable path; moving:", moving)
			}
		}
	})
	t.Run("another-path's-address", func(t *testing.T) {
		// Path 0's own address, and one path 1 was only seen to move to:
		// path 0 fails, path 1 goes back to its own.
		f := newProvisionalFixture(t)
		if err := f.server.bindPreparedPath(0, f.local, f.newer); err != nil {
			t.Fatal(err)
		}
		other := f.server.multipath.path(0).application
		other.validation.state = PathValidated
		other.budget.Validate()
		r, err := NewRouter(len(f.server.config.LocalCID), 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Add(f.server, f.old); err != nil {
			t.Fatal(err)
		}
		e := &ServerEndpoint{router: r, conns: []*Conn{f.server}, local: f.local, locals: map[netip.AddrPort]bool{f.local: true}, networks: map[*Conn]*networkOwner{f.server: {conn: f.server, primary: pathTuple{f.local, f.newer}, activationChecked: true}}, accepts: newAcceptQueue(0), announced: make(map[*Conn]bool)}
		f.send(f.old, wire.PingFrame{})
		f.send(f.newer, wire.PingFrame{})
		if f.a.network.remote != f.newer || f.a.migration.provisional == nil {
			t.Fatal("fixture: path 1 not on path 0's address")
		}
		e.HandleWriteError(&Outbound{Conn: f.server, Local: f.local, Peer: f.newer, Data: make([]byte, 100)}, errNetworkGone, f.now)
		if f.server.closed || f.server.multipath.abandoned[1] != nil || f.a.network.remote != f.old || f.a.migration.provisional != nil {
			t.Fatal("path 1 not back on its own address; closed:", f.server.closed)
		}
		if f.server.multipath.abandonment(0) == nil {
			t.Fatal("path 0 kept on an address that can't be sent to")
		}
	})
	t.Run("closed-socket", func(t *testing.T) {
		f := setup(t)
		f.send(f.newer, wire.PingFrame{})
		delete(f.e.locals, f.local)
		fail(f, f.newer, net.ErrClosed)
		if !f.server.closed {
			t.Fatal("kept on a closed socket")
		}
	})
	t.Run("recovery", func(t *testing.T) {
		// The packet that never left isn't the validated address's loss: its
		// data goes again there, and its timer runs for what is in flight.
		f := setup(t)
		queue := func() *sendItem {
			t.Helper()
			if err := f.server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
				t.Fatal(err)
			}
			q := f.a.space.queue
			return q[len(q)-1]
		}
		queue()
		if raw, err := f.server.nextPacketOnPath(1, f.now); err != nil || raw == nil {
			t.Fatal("nothing sent", err)
		}
		flight := f.a.sent.BytesInFlight
		f.send(f.newer, wire.PingFrame{})
		item := queue()
		if raw, err := f.server.nextPacketOnPath(1, f.now); err != nil || raw == nil {
			t.Fatal("nothing sent", err)
		}
		if f.a.sent.BytesInFlight <= flight {
			t.Fatal("packet not in flight")
		}
		*f.a.timer = recovery.Timer{} // as out of the address's credit
		failPacket(f, f.newer, 1, f.a.space.nextPN-1)
		kept(t, f)
		if f.a.sent.BytesInFlight != flight {
			t.Fatal("the unsent packet still in flight")
		}
		if !slices.Contains(f.a.space.queue, item) {
			t.Fatal("its frame not queued again")
		}
		if f.a.timer.Deadline().IsZero() {
			t.Fatal("no timer for the packet in flight")
		}
	})
	t.Run("idle", func(t *testing.T) {
		// Only a packet that left can be the one that restarts the idle
		// timeout.
		for _, probe := range []bool{false, true} {
			for _, later := range []bool{false, true} {
				f := setup(t)
				f.send(f.newer, wire.PingFrame{})
				c, before := f.server, f.server.idle
				f.now = f.now.Add(time.Second)
				var raw []byte
				var err error
				if probe {
					raw, _, err = c.nextMigrationProbe(1, f.now)
				} else {
					// The ACK owed goes first, on its own: it restarts nothing.
					if raw, err = c.nextPacketOnPath(1, f.now); err != nil || raw == nil || c.idle.restarted {
						t.Fatal("fixture: no ACK", err)
					}
					before = c.idle
					if err = c.queueFrameOnPath(1, wire.PingFrame{}); err == nil {
						raw, err = c.nextPacketOnPath(1, f.now)
					}
				}
				if err != nil || raw == nil || !c.idle.restarted {
					t.Fatal("fixture: nothing restarted the timeout", probe, err)
				}
				out := &Outbound{Conn: c, Local: f.local, Peer: f.newer, Data: raw, pathID: 1, number: f.a.space.nextPN - 1, pathPacket: true, idleBefore: before, idleRevision: c.idleRevision}
				if later {
					c.receivedIdleActivity(f.now.Add(time.Second))
					before = c.idle
				}
				f.e.HandleWriteError(out, syscall.EPERM, f.now)
				kept(t, f)
				if c.idle != before {
					t.Fatal("probe", probe, "later", later, "idle activity", c.idle, "want", before)
				}
			}
		}
	})
	t.Run("close", func(t *testing.T) {
		f := setup(t)
		f.send(f.newer, wire.PingFrame{})
		if err := f.server.CloseWithError(1, "bye", f.now); err != nil {
			t.Fatal(err)
		}
		first, err := f.server.nextClosingDatagram(f.now)
		if err != nil || first == nil || f.server.closing.network.remote != f.newer {
			t.Fatal("no close to the new address", err)
		}
		fail(f, f.newer, syscall.EPERM)
		if f.server.closed || f.server.closing.network.remote != f.old {
			t.Fatal("close not turned to the validated address")
		}
		again, err := f.server.nextClosingDatagram(f.now)
		if err != nil || !bytes.Equal(again, first) {
			t.Fatal("close not sent again", err)
		}
		// A packet from there is answered with the close, as any closing
		// connection's is.
		f.now = f.server.closing.nextResponse
		f.send2(f.old)
		if raw, err := f.server.nextClosingDatagram(f.now); err != nil || raw == nil {
			t.Fatal("a packet from the validated address not answered", err)
		}
		fail(f, f.old, syscall.EPERM)
		if !f.server.closed {
			t.Fatal("kept with nowhere to send the close")
		}
	})
	t.Run("close/heard", func(t *testing.T) {
		// Writes to the new address succeed, but the peer may still be at the
		// validated one: both get the close at once, and when heard from.
		for _, fresh := range []bool{false, true} {
			f := setup(t)
			delayed := f.pn // its original may come after the copy that moved sending
			f.pn++
			if fresh {
				f.freshProvisional()
			} else {
				f.send(f.newer, wire.PingFrame{})
			}
			if err := f.server.CloseWithError(1, "bye", f.now); err != nil {
				t.Fatal(err)
			}
			closeTo := func(want netip.AddrPort) {
				t.Helper()
				_, tuple, raw, err := f.server.nextBoundMultipathPacket(f.now)
				if err != nil || raw == nil || tuple.remote != want {
					t.Fatal("no close to", want, tuple.remote, len(raw), err)
				}
			}
			none := func() {
				t.Helper()
				if _, tuple, raw, err := f.server.nextBoundMultipathPacket(f.now); err != nil || raw != nil {
					t.Fatal("another close to", tuple.remote, err)
				}
			}
			closeTo(f.old)
			closeTo(f.newer)
			none()
			next := f.pn
			f.pn = delayed
			f.send2(f.old) // too soon for another
			f.pn = next
			none()
			f.now = f.now.Add(f.server.closing.interval)
			f.send2(f.old)
			closeTo(f.old)
			f.send2(f.newer)
			closeTo(f.newer)
			none()
			// No more is sent there than three times what came from there,
			// past the first.
			size := len(f.server.closing.validatedPackets[0])
			f.server.closing.validatedCredit = Amplification{credit: uint64(size - 1)}
			f.server.closing.answerValidated = true
			none()
			f.send2(f.old)
			credit := f.server.closing.validatedCredit.credit
			closeTo(f.old)
			if left := f.server.closing.validatedCredit.credit; left != credit-uint64(size) {
				t.Fatal("credit", credit, "left", left, "after a close of", size)
			}
			none()
			// The validated address failing costs only that answer.
			fail(f, f.old, syscall.EPERM)
			f.now = f.now.Add(f.server.closing.interval)
			f.send2(f.old)
			closeTo(f.old)
			f.send2(f.newer)
			closeTo(f.newer)
		}
	})
	t.Run("close/heard-early", func(t *testing.T) {
		// A packet too soon after the close, to either address, may mean that
		// it was lost: it is repeated there after the interval, though
		// nothing more comes, and once.
		for _, to := range []string{"old", "newer"} {
			f := setup(t)
			f.send(f.newer, wire.PingFrame{})
			if err := f.server.CloseWithError(1, "bye", f.now); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, _, raw, err := f.server.nextBoundMultipathPacket(f.now); err != nil || raw == nil {
					t.Fatal("no close", err)
				}
			}
			until := f.server.closing.until
			if at := f.server.RecoveryDeadline(); at != until {
				t.Fatal("something due before a packet came", at)
			}
			from := map[string]netip.AddrPort{"old": f.old, "newer": f.newer}[to]
			f.send2(from)
			if _, _, raw, err := f.server.nextBoundMultipathPacket(f.now); err != nil || raw != nil {
				t.Fatal("repeated at once", err)
			}
			at := f.server.RecoveryDeadline()
			if at != f.now.Add(f.server.closing.interval) {
				t.Fatal(to, "not due after the interval:", at.Sub(f.now))
			}
			f.now = at
			if err := f.server.HandleTimeout(f.now); err != nil {
				t.Fatal(err)
			}
			// Even if it can't be sent yet, its deadline mustn't stay due.
			if at := f.server.RecoveryDeadline(); at != until {
				t.Fatal(to, "still due:", at.Sub(f.now))
			}
			_, tuple, raw, err := f.server.nextBoundMultipathPacket(f.now)
			if err != nil || raw == nil || tuple.remote != from {
				t.Fatal("not repeated to", to, tuple.remote, err)
			}
			if _, _, raw, err := f.server.nextBoundMultipathPacket(f.now); err != nil || raw != nil {
				t.Fatal("repeated twice", err)
			}
			if at := f.server.RecoveryDeadline(); at != until {
				t.Fatal("due again", at)
			}
		}
	})
	t.Run("close/heard-early-then-refused", func(t *testing.T) {
		// The same when the new address then fails, and its own early packet
		// doesn't count: it says nothing about the validated one.
		for _, heard := range []bool{false, true} {
			f := setup(t)
			f.send(f.newer, wire.PingFrame{})
			if err := f.server.CloseWithError(1, "bye", f.now); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, _, raw, err := f.server.nextBoundMultipathPacket(f.now); err != nil || raw == nil {
					t.Fatal("no close", err)
				}
			}
			f.send2(f.newer)
			if heard {
				f.send2(f.old)
			}
			want := f.server.closing.until
			if heard {
				want = f.server.closing.validatedNext
			}
			fail(f, f.newer, syscall.EPERM)
			if f.server.closed || f.server.closing.network.remote != f.old {
				t.Fatal("close not turned to the validated address")
			}
			if at := f.server.RecoveryDeadline(); at != want {
				t.Fatal("heard", heard, "due in", at.Sub(f.now), "want", want.Sub(f.now))
			}
			if !heard {
				continue
			}
			f.now = want
			if err := f.server.HandleTimeout(f.now); err != nil {
				t.Fatal(err)
			}
			if _, tuple, raw, err := f.server.nextBoundMultipathPacket(f.now); err != nil || raw == nil || tuple.remote != f.old {
				t.Fatal("not repeated", tuple.remote, err)
			}
			if at := f.server.RecoveryDeadline(); at != f.server.closing.until {
				t.Fatal("due again", at.Sub(f.now))
			}
		}
	})
	t.Run("close/refused-again", func(t *testing.T) {
		// The validated address refuses every write while the peer there keeps
		// sending: one prompt retry, then one attempt an interval.
		f := setup(t)
		f.send(f.newer, wire.PingFrame{})
		if err := f.server.CloseWithError(1, "bye", f.now); err != nil {
			t.Fatal(err)
		}
		f.server.closing.until = f.now.Add(time.Hour)
		attempts := func() (n int) {
			for range 10 {
				for range 2 {
					_, tuple, raw, err := f.server.nextBoundMultipathPacket(f.now)
					if err != nil {
						t.Fatal(err)
					}
					if raw != nil && tuple.remote == f.old {
						n++
						f.server.closeToValidated(tuple, true)
					}
				}
				f.send2(f.old)
			}
			return n
		}
		if n := attempts(); n != 2 {
			t.Fatal("attempts at once:", n)
		}
		for range 3 {
			f.now = f.now.Add(f.server.closing.interval)
			f.send2(f.old)
			if n := attempts(); n != 1 {
				t.Fatal("attempts in an interval:", n)
			}
		}
	})
	t.Run("close/fall-back-after-refusals", func(t *testing.T) {
		// Two closes to the validated address were refused, then one to the
		// new address: the last resort goes at once, though the peer is quiet
		// and the interval isn't over, since nothing would wake to send it.
		f := setup(t)
		f.send(f.newer, wire.PingFrame{})
		if err := f.server.CloseWithError(1, "bye", f.now); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			_, tuple, raw, err := f.server.nextBoundMultipathPacket(f.now)
			if err != nil || raw == nil || tuple.remote != f.old {
				t.Fatal("no close to the validated address", tuple, err)
			}
			f.server.closeToValidated(tuple, true)
			f.send2(f.old)
		}
		_, tuple, raw, err := f.server.nextBoundMultipathPacket(f.now)
		if err != nil || raw == nil || tuple.remote != f.newer {
			t.Fatal("no close to the new address", tuple, err)
		}
		f.server.closeToValidated(tuple, true)
		if _, tuple, raw, err = f.server.nextBoundMultipathPacket(f.now); err != nil || raw == nil || tuple.remote != f.old {
			t.Fatal("the last resort waits for a timer there isn't", tuple, err)
		}
	})
	t.Run("close/heard-then-failed", func(t *testing.T) {
		// The validated address was sent the close already: falling back to it
		// is no reason to send another, nor to forget its limits.
		for _, answering := range []bool{false, true} {
			f := setup(t)
			f.send(f.newer, wire.PingFrame{})
			if err := f.server.CloseWithError(1, "bye", f.now); err != nil {
				t.Fatal(err)
			}
			next := func() (to netip.AddrPort) {
				t.Helper()
				_, tuple, raw, err := f.server.nextBoundMultipathPacket(f.now)
				if err != nil {
					t.Fatal(err)
				}
				if raw != nil {
					to = tuple.remote
				}
				return to
			}
			f.send2(f.old)
			if a, b := next(), next(); a != f.old || b != f.newer {
				t.Fatal("fixture: closes to", a, b)
			}
			s := f.server.closing
			interval := s.validatedNext
			if answering {
				f.now = interval
				s.validatedCredit = Amplification{}
				s.responseCredit = Amplification{credit: 5000} // the other address's
				s.answerValidated = true
			}
			fail(f, f.newer, syscall.EPERM)
			if to := next(); f.server.closed || to.IsValid() {
				t.Fatal("another close to", to)
			}
			if !answering {
				f.send2(f.old) // too soon
				if to := next(); to.IsValid() {
					t.Fatal("too soon a close to", to)
				}
				f.now = interval
				if to := next(); to.IsValid() {
					t.Fatal("unasked, a close to", to)
				}
				f.send2(f.old)
			} else {
				s.responseCredit = Amplification{credit: 5000} // the answer still due goes now
			}
			if to := next(); to != f.old {
				t.Fatal("no close to the validated address", to)
			}
		}
	})
	t.Run("close/no-second", func(t *testing.T) {
		// With no CID for the validated address, closing still completes.
		f := setup(t)
		f.freshProvisional()
		peers := f.server.multipath.paths[1].peer
		id := peers.currentID()
		id.cid = nil
		peers.setActive(peers.current, id)
		f.server.err = errMigrationState // as closing after a protocol error
		if err := f.server.startClosing(wire.ConnectionCloseFrame{ErrorCode: 1}, f.now, errMigrationState); err != nil {
			t.Fatal(err)
		}
		if f.server.closing == nil || f.server.closing.validated != nil || f.a.migration != nil {
			t.Fatal("closing not completed")
		}
	})
	t.Run("mtu-probe", func(t *testing.T) {
		for _, confirm := range []bool{false, true} {
			f := setup(t)
			search, err := newMTUSearch(1452)
			if err != nil {
				t.Fatal(err)
			}
			f.a.mtu = &search
			number := f.a.space.nextPN
			f.a.space.nextPN++
			if err := f.a.sent.OnSent(recovery.Application, recovery.Packet{Number: number, SentAt: f.now, Bytes: 1300, AckEliciting: true, InFlight: true, MTUProbe: true}); err != nil {
				t.Fatal(err)
			}
			if confirm {
				f.a.mtuBlackhole.confirming = true
				f.a.sentBlackholeProbe(number)
			} else if size, _ := search.next(); f.a.mtu.sent(number, size) != nil {
				t.Fatal("probe not recorded")
			}
			f.send(f.newer, wire.PingFrame{})
			failPacket(f, f.newer, 1, number)
			kept(t, f)
			if _, due := f.a.blackholeProbeDue(); due != confirm || f.a.mtuBlackhole.sent != 0 {
				t.Fatal("confirmation probe not due again", confirm)
			}
			if _, due := f.a.mtu.next(); !due || f.a.mtu.attempts != 0 {
				t.Fatal("search not free to probe again", confirm)
			}
		}
	})
	t.Run("close/fresh-cid", func(t *testing.T) {
		// The CID the new address was sent isn't used at the validated one.
		f := setup(t)
		f.freshProvisional()
		state := f.server.multipath.paths[1]
		home := state.peer.currentID()
		_, away := state.sendingID()
		if bytes.Equal(home.cid, away.cid) {
			t.Fatal("not on a fresh CID")
		}
		if err := f.server.CloseWithError(1, "bye", f.now); err != nil {
			t.Fatal(err)
		}
		remote := f.server.closing.network.remote
		first, err := f.server.nextClosingDatagram(f.now)
		if err != nil || !bytes.HasPrefix(first[1:], away.cid) {
			t.Fatal("close to the new address not on its CID", err)
		}
		fail(f, remote, syscall.EPERM)
		again, err := f.server.nextClosingDatagram(f.now)
		if err != nil || f.server.closing.network.remote != f.old || !bytes.HasPrefix(again[1:], home.cid) {
			t.Fatal("close to the validated address not on its own CID", err)
		}
		if bytes.Equal(first[1+len(away.cid):][:4], again[1+len(home.cid):][:4]) {
			t.Fatal("two packets with one number")
		}
	})
	t.Run("ack-only", func(t *testing.T) {
		// An ACK that never left is owed again.
		f := setup(t)
		f.send(f.newer, wire.PingFrame{})
		f.now = f.now.Add(time.Second)
		raw, err := f.server.nextPacketOnPath(1, f.now)
		number := f.a.space.nextPN - 1
		if err != nil || raw == nil || f.a.space.sent.get(number) != nil || !f.server.lastPathACKProbe(1, number).ack {
			t.Fatal("no ACK-only packet", err)
		}
		failPacket(f, f.newer, 1, number)
		kept(t, f)
		if raw, err := f.server.nextPacketOnPath(1, f.now); err != nil || raw == nil || !f.server.lastPathACKProbe(1, f.a.space.nextPN-1).ack {
			t.Fatal("ACK not sent again", err)
		}
	})
	t.Run("own-packet", func(t *testing.T) {
		// Only the packet that failed is withdrawn, not a newer one that left.
		f := setup(t)
		var numbers []uint64
		for range 2 {
			if err := f.server.queueFrameOnPath(1, wire.PingFrame{}); err != nil {
				t.Fatal(err)
			}
			if raw, err := f.server.nextPacketOnPath(1, f.now); err != nil || raw == nil {
				t.Fatal("nothing sent", err)
			}
			numbers = append(numbers, f.a.space.nextPN-1)
		}
		f.send(f.newer, wire.PingFrame{})
		failPacket(f, f.newer, 1, numbers[0])
		kept(t, f)
		if f.a.space.sent.get(numbers[0]) != nil || f.a.space.sent.get(numbers[1]) == nil {
			t.Fatal("withdrew the wrong packet")
		}
	})
	t.Run("own-migration", func(t *testing.T) {
		client, _ := sendingPathPair(t, wire.Version1)
		first, second, peer := netip.MustParseAddrPort("192.0.2.1:444"), netip.MustParseAddrPort("192.0.2.9:444"), netip.MustParseAddrPort("192.0.2.2:443")
		if err := client.bindPreparedPath(1, first, peer); err != nil {
			t.Fatal(err)
		}
		app := client.multipath.paths[1].application
		app.validation.state = PathValidated
		app.budget.Validate()
		if _, err := client.multipath.beginAbandon(0); err != nil {
			t.Fatal(err)
		}
		e, err := NewClientEndpoint(client, peer)
		if err != nil {
			t.Fatal(err)
		}
		e.networks = map[*Conn]*networkOwner{client: {conn: client, primary: pathTuple{first, peer}, activationChecked: true}}
		e.locals = map[netip.AddrPort]bool{first: true, second: true}
		now := time.Unix(101, 0)
		candidate, err := client.prepareLocalMigration(1, second, now)
		if err != nil {
			t.Fatal(err)
		}
		if raw, _, err := client.nextLocalMigrationProbe(1, now); err != nil || raw == nil {
			t.Fatal("no probe", err)
		}
		e.HandleWriteError(&Outbound{Conn: client, Local: second, Peer: peer, Data: make([]byte, 1200)}, errNetworkGone, now)
		if client.closed || client.multipath.abandoned[1] != nil || app.network.local != first {
			t.Fatal("cost the established path")
		}
		if len(app.localMigrations) != 0 || candidate.failure != errNetworkGone || candidate.validation.state != PathValidationFailed {
			t.Fatal("migration not ended with the write's error", candidate.failure)
		}
	})
}

// send2 is send to a closing server.
func (f *provisionalFixture) send2(remote netip.AddrPort) {
	f.t.Helper()
	state := f.client.multipath.paths[f.id]
	raw := sealPathPayload(f.t, f.client.writeKeys(applicationSpace), state.peer.active[state.peer.current].cid, uint32(f.id), f.pn, append([]byte{1}, make([]byte, 100)...))
	f.pn++
	f.server.handleBoundMultipathPacket(raw, f.local, remote, f.now)
}

// A packet handed to the socket owner names itself, for its write's failure.
func TestOutboundNamesPathPacket(t *testing.T) {
	c, _, e := batchTestPair(t, wire.Version1, true)
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, []byte("hello"), false)
	out, err := e.NextDatagram(time.Unix(101, 0))
	if err != nil || out == nil {
		t.Fatal("no packet", err)
	}
	if !out.pathPacket || out.pathID != 0 || out.number != c.batchPath().space.nextPN-1 || out.idleRevision != c.idleRevision {
		t.Fatal("packet not named", out.pathPacket, out.pathID, out.number)
	}
}

// The same, for a write whose failure the socket's writer reports later.
// If the network went away partway through a batch, the peer may acknowledge
// the part that left, so none of it is cancelled.
func TestQueuedWriteFailureOnUnprovenAddress(t *testing.T) {
	setup := func(t *testing.T) (c *Conn, s *UDPServer, entry *writeEntry, home pathTuple, now time.Time) {
		c, _, e := batchTestPair(t, wire.Version1, true)
		openWindow(c)
		id, err := c.OpenStream(false)
		if err != nil {
			t.Fatal(err)
		}
		writeQueued(t, c, id, make([]byte, 20*1400), false)
		now = time.Unix(101, 0)
		entry = queuedBatch(t, c, e, now)
		// As if the write went to an address the peer had just moved to.
		app := c.batchPath()
		home = pathTuple{app.network.local, netip.MustParseAddrPort("127.0.0.1:444")}
		moved := &migrationCandidate{tuple: *app.network}
		app.migration = &migrationSelection{validated: home, validatedBudget: *app.budget, candidate: moved, provisional: moved}
		return c, pipelineTestServer(e), entry, home, now
	}
	t.Run("partly-sent", func(t *testing.T) {
		c, s, entry, home, now := setup(t)
		app := c.batchPath()
		flight := app.sent.BytesInFlight
		if !s.settleWrite(writeCompletion{entry: entry, err: errNetworkGone, partial: true, final: true}, now) || c.closed {
			t.Fatal("cost the connection")
		}
		if *app.network != home || app.migration.candidate != nil {
			t.Fatal("not sending to the validated address", *app.network)
		}
		if app.sent.BytesInFlight != flight {
			t.Fatal("sent packets cancelled")
		}
		ack := wire.AckFrame{Ranges: []wire.AckRange{{Smallest: entry.first, Largest: entry.first}}}
		if _, err := app.sent.OnACK(recovery.Application, ack, now.Add(50*time.Millisecond), 0, 25*time.Millisecond, true); err != nil {
			t.Fatal("ACK of the part that left:", err)
		}
	})
	for _, cause := range []error{syscall.EPERM, errNetworkGone} {
		t.Run("move/"+cause.Error(), func(t *testing.T) {
			c, s, entry, home, now := setup(t)
			app := c.batchPath()
			if app.sent.BytesInFlight == 0 || !c.idle.restarted {
				t.Fatal("nothing in flight")
			}
			if !s.settleWrite(writeCompletion{entry: entry, err: cause, final: true}, now) || c.closed {
				t.Fatal("cost the connection")
			}
			if *app.network != home || app.migration.candidate != nil {
				t.Fatal("not sending to the validated address", *app.network)
			}
			if app.sent.BytesInFlight != 0 {
				t.Fatal("the unsent batch still in flight")
			}
			if c.idle.restarted {
				t.Fatal("the unsent batch restarted the idle timeout")
			}
			if !c.moreToSend() {
				t.Fatal("its data not queued again")
			}
		})
	}
	t.Run("close", func(t *testing.T) {
		c, s, entry, home, now := setup(t)
		if err := c.CloseWithError(1, "bye", now); err != nil {
			t.Fatal(err)
		}
		if raw, err := c.nextClosingDatagram(now); err != nil || raw == nil {
			t.Fatal("no close", err)
		}
		if !s.settleWrite(writeCompletion{entry: entry, err: syscall.EPERM, final: true}, now) || c.closed || *c.closing.network != home {
			t.Fatal("close not turned to the validated address")
		}
		if raw, err := c.nextClosingDatagram(now); err != nil || raw == nil {
			t.Fatal("close not sent again", err)
		}
	})
	t.Run("close-both-queued", func(t *testing.T) {
		// The close is queued to both addresses, and refused at both: the
		// second refusal has it sent to the validated address again, once.
		c, s, entry, home, now := setup(t)
		if err := c.CloseWithError(1, "bye", now); err != nil {
			t.Fatal(err)
		}
		if raw, err := c.nextClosingDatagram(now); err != nil || raw == nil {
			t.Fatal("no close", err)
		}
		if raw, err := c.nextValidatedClose(now); err != nil || raw == nil {
			t.Fatal("no close to the validated address", err)
		}
		c.queuedWrites = 2
		refuse := func(to pathTuple) bool {
			entry.network, entry.peer, entry.closing = &to, to.remote, true
			again := s.settleWrite(writeCompletion{entry: entry, err: syscall.EPERM, final: true}, now)
			c.queuedWrites--
			return again
		}
		if !refuse(*c.closing.network) || c.closed || *c.closing.network != home {
			t.Fatal("close not turned to the validated address")
		}
		if raw, err := c.nextClosingDatagram(now); err != nil || raw != nil {
			t.Fatal("sent again before the queued one failed", err)
		}
		if !refuse(home) || c.closed {
			t.Fatal("a refused close not noticed")
		}
		if raw, err := c.nextClosingDatagram(now); err != nil || raw == nil {
			t.Fatal("close not sent again", err)
		}
		if refuse(home) || c.closed {
			t.Fatal("sent again more than once")
		}
	})
	t.Run("close-both-queued/validated-first", func(t *testing.T) {
		// As above, refused at the validated address first, for the close or
		// for data queued before it.
		c, s, entry, home, now := setup(t)
		if err := c.CloseWithError(1, "bye", now); err != nil {
			t.Fatal(err)
		}
		if raw, err := c.nextValidatedClose(now); err != nil || raw == nil {
			t.Fatal("no close to the validated address", err)
		}
		if raw, err := c.nextClosingDatagram(now); err != nil || raw == nil {
			t.Fatal("no close", err)
		}
		c.queuedWrites = 3
		for i, to := range []pathTuple{home, home, *c.closing.network} {
			entry.network, entry.peer, entry.closing = &to, to.remote, i > 0
			if !s.settleWrite(writeCompletion{entry: entry, err: syscall.EPERM, final: true}, now) || c.closed {
				t.Fatal("refusal not noticed at", to)
			}
			c.queuedWrites--
		}
		if raw, err := c.nextClosingDatagram(now); err != nil || raw == nil || *c.closing.network != home {
			t.Fatal("close not sent again", err)
		}
	})
	t.Run("close-answer-due", func(t *testing.T) {
		// A write queued to the validated address is refused after a packet
		// from there asked for the close: it is still answered, once.
		c, s, entry, home, now := setup(t)
		if err := c.CloseWithError(1, "bye", now); err != nil {
			t.Fatal(err)
		}
		c.closing.answerValidated = true
		entry.network, entry.peer, entry.closing = &home, home.remote, true
		for _, due := range []bool{true, false} {
			if !s.settleWrite(writeCompletion{entry: entry, err: syscall.EPERM, final: true}, now) || c.closed {
				t.Fatal("cost the connection")
			}
			if c.closing.closeAnswersValidated(now) != due {
				t.Fatal("answer due", !due)
			}
			if due {
				if raw, err := c.nextValidatedClose(now); err != nil || raw == nil {
					t.Fatal("no answer", err)
				}
			}
		}
	})
	t.Run("idle", func(t *testing.T) {
		// Three writes queued, some refused, settled in order: the idle timeout
		// is as if the refused ones had never been built. The path's recovery
		// may be replaced meanwhile, as by a move to another IP.
		for left := range 8 {
			for _, received := range []bool{false, true} {
				for _, replaced := range []bool{false, true} {
					c, s, one, _, now := setup(t)
					app := c.batchPath()
					moving := app.migration
					app.migration = nil // no batch is built during a move
					want := one.idleBefore
					entries := []*writeEntry{one}
					for i := range 2 {
						if received && i == 1 {
							c.receivedIdleActivity(now.Add(1500 * time.Millisecond))
						}
						entries = append(entries, queuedBatch(t, c, s.endpoint, now.Add(time.Duration(i+1)*time.Second)))
					}
					app.migration = moving
					for i := range entries {
						if received && i == 2 {
							want.received(now.Add(1500 * time.Millisecond))
						}
						if left&(1<<i) != 0 {
							want.sent(now.Add(time.Duration(i)*time.Second), true)
						}
					}
					if replaced {
						sent, err := recovery.NewSent(64)
						if err != nil {
							t.Fatal(err)
						}
						app.sent = sent
					}
					for i, entry := range entries {
						done := writeCompletion{entry: entry, final: true}
						if left&(1<<i) == 0 {
							done.err = syscall.EPERM
						}
						s.settleWrite(done, now)
						if c.closed {
							t.Fatal("cost the connection", left, i)
						}
					}
					if c.idle != want {
						t.Fatal(left, received, replaced, "idle activity", c.idle, "want", want)
					}
				}
			}
		}
	})
	t.Run("close-after-large-data", func(t *testing.T) {
		// Data too large for the link says nothing about the close.
		c, s, entry, home, now := setup(t)
		if err := c.CloseWithError(1, "bye", now); err != nil {
			t.Fatal(err)
		}
		entry.segment = minimumQUICMTU + 1
		for _, to := range []pathTuple{*c.closing.network, home} {
			entry.network, entry.peer = &to, to.remote
			at := *c.closing.network
			if s.settleWrite(writeCompletion{entry: entry, err: syscall.EMSGSIZE, final: true}, now) || c.closing.validated == nil || *c.closing.network != at {
				t.Fatal("close changed by a failed data write to", to)
			}
		}
	})
	t.Run("validated", func(t *testing.T) {
		c, s, entry, _, now := setup(t)
		c.batchPath().migration = nil // the write went to the path's own address
		if !s.settleWrite(writeCompletion{entry: entry, err: syscall.EPERM, final: true}, now) || !c.closed {
			t.Fatal("kept a path that can't be sent on")
		}
	})
}
