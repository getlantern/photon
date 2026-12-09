package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/recovery"
	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

// The local maximum path ID keeps capacity IDs open: each abandoned ID whose
// state is gone releases one, and a retained one does not. It stops below the
// tombstone limit.
func TestPathLimitTarget(t *testing.T) {
	p, err := newPathCIDs([]byte("local000"), []byte("remote00"), 3, 3, 2, 2, 4)
	if err != nil {
		t.Fatal(err)
	}
	if got := p.localMaximumTarget(); got != 3 {
		t.Fatal("initial target", got)
	}
	// Abandoned before it held any state: released at once.
	if _, err := p.stop(3); err != nil {
		t.Fatal(err)
	}
	if got := p.localMaximumTarget(); got != 4 {
		t.Fatal("stateless abandonment", got)
	}
	if _, err := p.receiveNew(pathNew(1, 0, 0, "pathone0")); err != nil {
		t.Fatal(err)
	}
	if _, err := p.stop(1); err != nil {
		t.Fatal(err)
	}
	if got := p.localMaximumTarget(); got != 4 {
		t.Fatal("retained path released early", got)
	}
	p.deletePath(1)
	if got := p.localMaximumTarget(); got != 5 {
		t.Fatal("collected path not released", got)
	}

	p, err = newPathCIDs([]byte("local000"), []byte("remote00"), 63, 63, 2, 2, 64)
	if err != nil {
		t.Fatal(err)
	}
	for id := uint64(100); len(p.abandoned) < maxAbandonedPaths; id++ {
		if _, err := p.stop(id); err != nil {
			t.Fatal(err)
		}
	}
	if got := p.localMaximumTarget(); got != maxAbandonedPaths-1 {
		t.Fatal("target passed the tombstone limit", got)
	}
}

func queuedFrames[T wire.Frame](c *Conn) []T {
	var out []T
	for _, state := range c.multipath.all() {
		if state.application == nil {
			continue
		}
		for _, item := range state.application.space.queue {
			if f, ok := item.frame.(T); ok {
				out = append(out, f)
			}
		}
	}
	return out
}

// A released ID raises the local maximum only once MAX_PATH_ID is queued:
// a full send buffer leaves it for the next call. It is sent once.
func TestRefreshPathLimitsSendsMaxPathID(t *testing.T) {
	c, _, _ := pathDecodeFixture(t, wire.Version1)
	if _, err := c.multipath.stop(3); err != nil {
		t.Fatal(err)
	}
	queued := c.queuedBytes
	c.queuedBytes = maxSendBytes
	if err := c.refreshPathLimits(); err != nil {
		t.Fatal(err)
	}
	if c.multipath.localMax != 3 || len(queuedFrames[wire.MaxPathIDFrame](c)) != 0 {
		t.Fatal("raised the maximum without telling the peer", c.multipath.localMax)
	}
	c.queuedBytes = queued
	for range 2 {
		if err := c.refreshPathLimits(); err != nil {
			t.Fatal(err)
		}
	}
	frames := queuedFrames[wire.MaxPathIDFrame](c)
	if c.multipath.localMax != 4 || len(frames) != 1 || frames[0].Maximum != 4 {
		t.Fatal("MAX_PATH_ID", c.multipath.localMax, frames)
	}
}

// Under EnableMultipath, a peer's MAX_PATH_ID leads to CIDs for each path ID
// both maxima now allow and the path capacity has room for.
func TestMaxPathIDAdvertisesNewPaths(t *testing.T) {
	c, keys, _ := pathDecodeFixture(t, wire.Version1)
	c.config.EnableMultipath = true
	c.multipath.advertisedThrough = 3
	c.multipath.localMax = 9
	payload, _ := (wire.MaxPathIDFrame{Maximum: 9}).Append(nil)
	if err := c.handleMultipathPacket(sealPathPayload(t, keys, c.config.LocalCID, 0, 100, payload), time.Unix(101, 0)); err != nil {
		t.Fatal(err)
	}
	advertised := map[uint64]bool{}
	for _, f := range queuedFrames[wire.PathNewConnectionIDFrame](c) {
		advertised[f.PathID] = true
	}
	// Paths 0 and 1 hold two of the four slots.
	if len(advertised) != 2 || !advertised[4] || !advertised[5] || c.multipath.advertisedThrough != 5 {
		t.Fatal("advertised", advertised, c.multipath.advertisedThrough)
	}
}

// A client opening a path above the peer's maximum waits and sends
// PATHS_BLOCKED; one waiting for the peer's CIDs sends PATH_CIDS_BLOCKED.
// Neither wait consumes the ID, and the path opens once the CIDs arrive.
func TestOpenPathBlockedFrames(t *testing.T) {
	clientMax, serverMax := uint64(3), uint64(1)
	client, template := negotiatedPathPair(t, wire.Version1, &clientMax, &serverMax)
	codec, _ := token.NewRetryTokens([32]byte{17}, nil, time.Minute)
	endpoint, err := NewServerEndpoint(template.config, codec, 4)
	if err != nil {
		t.Fatal(err)
	}
	openSocket := func() *net.UDPConn {
		t.Helper()
		s, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	ss, cs := openSocket(), openSocket()
	sr, err := NewUDPServer(ss, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sr.Close() })
	remote := ss.LocalAddr().(*net.UDPAddr).AddrPort()
	ce, err := NewClientEndpoint(client, remote)
	if err != nil {
		t.Fatal(err)
	}
	cr, err := NewUDPServer(cs, ce)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cr.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	server, _, err := sr.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := cr.Wait(ctx, func(*ServerEndpoint) (bool, error) { return client.confirmed && client.multipath != nil, nil }); err != nil {
		t.Fatal(err)
	}
	// Capacity two keeps the server's maximum at 1: with four, its first
	// timer would raise it to 3 (path_limits.go) during the waits below.
	if err := sr.Wait(ctx, func(*ServerEndpoint) (bool, error) {
		if server.multipath == nil {
			return false, nil
		}
		server.multipath.capacity = 2
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	bind := netip.MustParseAddrPort("127.0.0.1:0")
	waitShort := func(id uint64) error {
		short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
		defer stop()
		_, err := cr.OpenPath(short, client, id, bind, remote)
		return err
	}
	if err := waitShort(2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("path above the peer's maximum", err)
	}
	if err := cr.Do(ctx, func(*ServerEndpoint) error {
		if p := client.multipath; !p.pathsBlockedSent || p.pathsBlockedAt != 1 || p.highestInitiated != 0 {
			return errors.New("no PATHS_BLOCKED, or the wait consumed the ID")
		}
		return client.advertisePathCIDs(1)
	}); err != nil {
		t.Fatal(err)
	}
	// The server has issued no CIDs for path 1.
	if err := waitShort(1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("path without the peer's CIDs", err)
	}
	if err := cr.Do(ctx, func(*ServerEndpoint) error {
		if p := client.multipath; p.cidsBlocked[1] != 0 || len(p.cidsBlocked) != 1 || p.highestInitiated != 0 {
			return errors.New("no PATH_CIDS_BLOCKED, or the wait consumed the ID")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := sr.Do(ctx, func(*ServerEndpoint) error { return server.advertisePathCIDs(1) }); err != nil {
		t.Fatal(err)
	}
	if _, err := cr.OpenPath(ctx, client, 1, bind, remote); err != nil {
		t.Fatal("path did not open after the CIDs arrived", err)
	}
}

// Under EnableMultipath, a PATH_CIDS_BLOCKED for a path whose CIDs are still
// pending issues them, as far as capacity allows.
func TestAnswerPathCIDsBlocked(t *testing.T) {
	c, keys, _ := pathDecodeFixture(t, wire.Version1)
	c.config.EnableMultipath = true
	c.multipath.advertisedThrough = 1
	payload, _ := (wire.PathCIDsBlockedFrame{PathID: 2}).Append(nil)
	if err := c.handleMultipathPacket(sealPathPayload(t, keys, c.config.LocalCID, 0, 100, payload), time.Unix(101, 0)); err != nil {
		t.Fatal(err)
	}
	advertised := map[uint64]bool{}
	for _, f := range queuedFrames[wire.PathNewConnectionIDFrame](c) {
		advertised[f.PathID] = true
	}
	if len(advertised) != 2 || !advertised[2] || !advertised[3] || c.multipath.advertisedThrough != 3 {
		t.Fatal("pending paths not advertised", advertised, c.multipath.advertisedThrough)
	}
}

// Each BLOCKED frame goes out once per limit: again only when the peer's
// maximum, or the path and sequence awaited, changes. PATH_CIDS_BLOCKED
// names the sequence after the highest the peer has issued.
func TestBlockedFramesOncePerLimit(t *testing.T) {
	c, _, _ := pathDecodeFixture(t, wire.Version1)
	for range 2 {
		if err := c.queuePathsBlocked(); err != nil {
			t.Fatal(err)
		}
	}
	c.multipath.peerMax = 5
	if err := c.queuePathsBlocked(); err != nil {
		t.Fatal(err)
	}
	paths := queuedFrames[wire.PathsBlockedFrame](c)
	if len(paths) != 2 || paths[0].Maximum != 3 || paths[1].Maximum != 5 {
		t.Fatal("PATHS_BLOCKED", paths)
	}
	for _, f := range []wire.PathNewConnectionIDFrame{pathNew(1, 0, 0, "peerone0"), pathNew(1, 1, 0, "peerone1")} {
		if _, err := c.multipath.receiveNew(f); err != nil {
			t.Fatal(err)
		}
	}
	// Two waits alternating, as concurrent OpenPath calls re-run, send one
	// frame each.
	for _, id := range []uint64{1, 2, 1, 2, 1} {
		if err := c.queuePathCIDsBlocked(id); err != nil {
			t.Fatal(err)
		}
	}
	cids := queuedFrames[wire.PathCIDsBlockedFrame](c)
	if len(cids) != 2 || cids[0] != (wire.PathCIDsBlockedFrame{PathID: 1, NextSequence: 2}) || cids[1] != (wire.PathCIDsBlockedFrame{PathID: 2}) {
		t.Fatal("PATH_CIDS_BLOCKED", cids)
	}
}

// Under EnableMultipath, activation issues CIDs for every path ID both
// maxima allow, before any timer runs.
func TestActivationAdvertisesPaths(t *testing.T) {
	three := uint64(3)
	client, server := negotiatedPathPair(t, wire.Version1, &three, &three)
	drivePair(t, client, server, false, false)
	client.config.EnableMultipath = true
	owner, err := newNetworkOwner(client, netip.MustParseAddrPort("192.0.2.1:443"), netip.MustParseAddrPort("192.0.2.2:444"))
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.activate(time.Unix(101, 0)); err != nil {
		t.Fatal(err)
	}
	advertised := map[uint64]bool{}
	for _, f := range queuedFrames[wire.PathNewConnectionIDFrame](client) {
		advertised[f.PathID] = true
	}
	if len(advertised) != 3 || !advertised[1] || !advertised[2] || !advertised[3] || client.multipath.advertisedThrough != 3 {
		t.Fatal("activation advertised", advertised)
	}
}

// A peer's PATH_ABANDON for an ID that never held state releases it at once:
// MAX_PATH_ID goes out with the reply.
func TestUnusedPathAbandonRaisesLimit(t *testing.T) {
	c, keys, _ := pathDecodeFixture(t, wire.Version1)
	if c.multipath.path(3) != nil {
		t.Fatal("fixture path 3 holds state")
	}
	payload, _ := (wire.PathAbandonFrame{PathID: 3}).Append(nil)
	if err := c.handleMultipathPacket(sealPathPayload(t, keys, c.config.LocalCID, 0, 100, payload), time.Unix(101, 0)); err != nil {
		t.Fatal(err)
	}
	frames := queuedFrames[wire.MaxPathIDFrame](c)
	if c.multipath.localMax != 4 || len(frames) != 1 || frames[0].Maximum != 4 {
		t.Fatal("unused abandonment not released", c.multipath.localMax, frames)
	}
}

// Initiating a higher ID abandons the unused IDs it skipped, so they don't
// hold path capacity for the connection's life. One that can't be queued is
// retried on the next refresh, and none is abandoned twice.
func TestInitiationAbandonsSkippedPaths(t *testing.T) {
	c, _, _ := pathDecodeFixture(t, wire.Version1)
	p := c.multipath
	// Path 1 is in use; initiating 3 skipped 2.
	p.highestInitiated = 3
	queued := c.queuedBytes
	c.queuedBytes = maxSendBytes
	c.abandonSkippedPaths()
	if len(queuedFrames[wire.PathAbandonFrame](c)) != 0 || p.skippedThrough != 1 || p.abandonment(2) != nil || !p.limitsDeferred {
		t.Fatal("abandoned without queue room", p.skippedThrough)
	}
	c.queuedBytes = queued
	for range 2 {
		if err := c.refreshPathLimits(); err != nil {
			t.Fatal(err)
		}
	}
	frames := queuedFrames[wire.PathAbandonFrame](c)
	if len(frames) != 1 || frames[0] != (wire.PathAbandonFrame{PathID: 2}) {
		t.Fatal("skipped ID not abandoned once with NO_ERROR", frames)
	}
	if a := p.abandonment(2); a == nil || !a.sent || p.abandonment(1) != nil || p.skippedThrough != 2 {
		t.Fatal("abandonment state", p.abandonment(1), p.abandonment(2), p.skippedThrough)
	}
}

// The maximum path ID rises only as far as the connection's lifetime CID
// budget can give the new IDs CIDs, and a path that gets none stays
// unadvertised.
func TestPathLimitWithinCIDBudget(t *testing.T) {
	c, _, _ := pathDecodeFixture(t, wire.Version1)
	c.config.EnableMultipath = true
	p := c.multipath
	p.advertisedThrough = 3
	for _, id := range []uint64{2, 3} {
		if _, err := p.stop(id); err != nil {
			t.Fatal(err)
		}
	}
	// Room for one more path's CIDs: two, at the peer's limit of two.
	leaveLifetime(t, p.localTemplate, 2)
	// An ID still awaiting its advertisement has first claim on the budget.
	p.advertisedThrough = 2
	if err := c.refreshPathLimits(); err != nil {
		t.Fatal(err)
	}
	if p.localMax != 3 {
		t.Fatal("raised past the CIDs a pending advertisement needs", p.localMax)
	}
	p.advertisedThrough = 3
	if err := c.refreshPathLimits(); err != nil {
		t.Fatal(err)
	}
	if p.localMax != 4 {
		t.Fatal("raised past the CID budget", p.localMax, p.localMaximumTarget())
	}
	p.peerMax = 4
	if err := c.advertiseNewPaths(); err != nil {
		t.Fatal(err)
	}
	if p.advertisedThrough != 4 || p.localTemplate.remainingLifetime() != 0 {
		t.Fatal("budgeted path not advertised", p.advertisedThrough)
	}
	// With the stream spent, a further ID gets no CIDs and isn't advertised.
	// (The budget subtracts the remembered CIDs the stream may skip; the
	// stream may still hold that many values, which it issues.)
	if s := p.localTemplate.ids.stream; s != nil {
		s.next = ^uint64(0)
	}
	p.localMax, p.peerMax = 5, 5
	if err := c.advertiseNewPaths(); err != nil {
		t.Fatal(err)
	}
	if p.advertisedThrough != 4 {
		t.Fatal("advertised a path without CIDs", p.advertisedThrough)
	}
}

// Initiating a path abandons the IDs it skipped right away, without waiting
// for a timer.
func TestInitiationAbandonsSkippedAtOnce(t *testing.T) {
	c, _, _ := pathDecodeFixture(t, wire.Version1)
	p := c.multipath
	if _, err := p.issue(3); err != nil {
		t.Fatal(err)
	}
	for seq := range p.path(3).local.active {
		p.markSent(3, seq)
	}
	if _, err := p.receiveNew(pathNew(3, 0, 0, "peerthr0")); err != nil {
		t.Fatal(err)
	}
	// The peer disables active migration to its handshake address only.
	c.handshakeRemote = netip.MustParseAddrPort("192.0.2.9:443")
	if err := c.initiateMultipathPath(3, netip.MustParseAddrPort("192.0.2.1:5000"), netip.MustParseAddrPort("192.0.2.2:443")); err != nil {
		t.Fatal(err)
	}
	frames := queuedFrames[wire.PathAbandonFrame](c)
	if len(frames) != 1 || frames[0].PathID != 2 || p.abandonment(2) == nil {
		t.Fatal("skipped ID not abandoned at initiation", frames)
	}
}

// A MAX_PATH_ID deferred by a full send buffer goes out on the next ACK,
// without waiting for a timer an idle connection may never arm.
func TestDeferredPathLimitRetriedOnACK(t *testing.T) {
	c, keys, _ := pathDecodeFixture(t, wire.Version1)
	p := c.multipath
	if _, err := p.stop(3); err != nil {
		t.Fatal(err)
	}
	queued := c.queuedBytes
	c.queuedBytes = maxSendBytes
	if err := c.refreshPathLimits(); err != nil {
		t.Fatal(err)
	}
	if !p.limitsDeferred || p.localMax != 3 {
		t.Fatal("deferral not recorded", p.limitsDeferred, p.localMax)
	}
	c.queuedBytes = queued
	app := p.path(0).application
	now := time.Unix(101, 0)
	next := app.space.nextPN
	if err := app.recordSent(recovery.Packet{Number: next, SentAt: now, Bytes: 1200, AckEliciting: true, InFlight: true}); err != nil {
		t.Fatal(err)
	}
	payload, _ := (wire.AckFrame{Ranges: []wire.AckRange{{Smallest: next, Largest: next}}}).Append(nil)
	if err := c.handleMultipathPacket(sealPathPayload(t, keys, c.config.LocalCID, 0, 100, payload), now.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	frames := queuedFrames[wire.MaxPathIDFrame](c)
	if p.limitsDeferred || p.localMax != 4 || len(frames) != 1 || frames[0].Maximum != 4 {
		t.Fatal("deferred MAX_PATH_ID not retried on ACK", p.limitsDeferred, p.localMax, frames)
	}
}

// An advertisement that doesn't fit the send buffer is left for the next
// refresh, flagged so an ACK makes it.
func TestDeferredAdvertisementFlagged(t *testing.T) {
	c, _, _ := pathDecodeFixture(t, wire.Version1)
	c.config.EnableMultipath = true
	p := c.multipath
	p.advertisedThrough, p.localMax, p.peerMax = 1, 5, 5
	c.queuedBytes = maxSendBytes
	if err := c.advertiseNewPaths(); err != nil {
		t.Fatal(err)
	}
	if !p.limitsDeferred || p.advertisedThrough != 1 {
		t.Fatal("deferred advertisement", p.limitsDeferred, p.advertisedThrough)
	}
}

// leaveLifetime spends l's connection's CID lifetime down to n more.
func leaveLifetime(t *testing.T, l *localIDs, n int) {
	t.Helper()
	if s := l.ids.stream; s != nil {
		// The budget also leaves out the remembered IDs the stream skips.
		left := uint64(n + len(l.ids.issued))
		if bits := 8 * s.length; bits < 63 {
			s.next = uint64(1)<<bits - left
		} else {
			s.next = ^uint64(0) - left
		}
	} else {
		for i := 0; l.remainingLifetime() > n; i++ {
			l.ids.remember([]byte(fmt.Sprintf("filler%04d", i)))
		}
	}
	if l.remainingLifetime() != n {
		t.Fatal("lifetime left", l.remainingLifetime())
	}
}
