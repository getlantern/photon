package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
)

// spareStorage names storage c holds only for reuse.
func spareStorage(c *Conn) []string {
	var held []string
	add := func(name string, holds bool) {
		if holds {
			held = append(held, name)
		}
	}
	add("received packet", c.received.plain != nil || c.received.frames != nil)
	add("decoding", c.decodeScratch != nil || c.decodeFrames != nil)
	add("ACK", c.ackScratch != nil)
	add("send buffers", len(c.sendBuffers) != 0 || c.cachedSendBufferBytes != 0)
	for i := range c.spaces {
		add("queue", len(c.spaces[i].queue) == 0 && c.spaces[i].queueBase != nil)
		add("sent items", c.spaces[i].sent.len() == 0 && c.spaces[i].sent.slots != nil)
		add("last item scanned", c.spaces[i].uniformTail != nil)
		add("untracked", len(c.spaces[i].untracked) == 0 && c.spaces[i].untracked != nil)
	}
	if c.multipath != nil {
		for _, entry := range c.multipath.order {
			add("path ACK", entry.state.application != nil && entry.state.application.ackScratch != nil)
		}
	}
	return held
}

// A connection releases its storage at the first look that finds no activity
// since the one before, and the watch then needs no timer.
func TestQuietWatch(t *testing.T) {
	busy, quiet := testPair(t, wire.Version1, streamParameters())
	drivePair(t, busy, quiet, false, false)
	if len(spareStorage(quiet)) == 0 || len(spareStorage(busy)) == 0 {
		t.Fatal("a handshake left no spare storage to release")
	}
	var w quietWatch
	if !w.deadline().IsZero() {
		t.Fatal("a deadline with nothing to watch")
	}
	w.active(busy)
	w.active(quiet)
	w.active(quiet)
	if len(w.conns) != 2 {
		t.Fatal("watching", len(w.conns))
	}
	due := w.deadline()
	if wait := time.Until(due); wait <= 0 || wait > quietInterval {
		t.Fatal("first look in", wait)
	}
	if w.look(due.Add(-time.Millisecond)); !w.deadline().Equal(due) || !quiet.quietActive {
		t.Fatal("looked early")
	}
	w.look(due)
	if len(w.conns) != 2 || len(spareStorage(quiet)) == 0 {
		t.Fatal("released within an interval of its activity")
	}
	w.active(busy)
	w.look(w.deadline())
	if len(w.conns) != 1 || w.conns[0] != busy || len(spareStorage(busy)) == 0 {
		t.Fatal("the active connection isn't watched as before")
	}
	if held := spareStorage(quiet); len(held) != 0 {
		t.Fatal("the quiet connection still holds", held)
	}
	w.look(w.deadline())
	if len(w.conns) != 0 || !w.deadline().IsZero() {
		t.Fatal("still watching")
	}
	// Activity starts it over.
	if w.active(quiet); len(w.conns) != 1 || w.deadline().IsZero() {
		t.Fatal("not watching again")
	}
}

// A removed connection leaves the watch at once, wherever it is in it, and
// nothing that touches it later puts it back.
func TestQuietWatchRemove(t *testing.T) {
	var w quietWatch
	conns := make([]*Conn, 5)
	for i := range conns {
		conns[i] = &Conn{}
		w.active(conns[i])
	}
	all := w.conns[:5]
	for left, i := range []int{1, 4, 0, 2, 3} {
		w.remove(conns[i])
		w.active(conns[i])
		if len(w.conns) != 4-left || all[4-left] != nil {
			t.Fatal("after removing", i, "watching", len(w.conns))
		}
		for place, c := range w.conns {
			if c == conns[i] || c.quietPlace != place+1 {
				t.Fatal("after removing", i, "place", place, "is wrong")
			}
		}
	}
	if w.conns != nil || !w.deadline().IsZero() {
		t.Fatal("still watching")
	}
	w.remove(&Conn{}) // never watched
}

// Releasing storage at any point of a lossy transfer, with packets in flight
// and data queued, loses nothing.
func TestReleaseSpareStorageMidTransfer(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	want := make([]byte, 60_000)
	for i := range want {
		want[i] = byte(i * 7 / 5)
	}
	now := time.Unix(200, 0)
	var got []byte
	left, sent, queued := want, 0, 0
	untracked := false
	release := func(c *Conn) {
		t.Helper()
		untracked = untracked || slices.Contains(spareStorage(c), "untracked")
		c.releaseSpareStorage()
		if held := spareStorage(c); len(held) != 0 {
			t.Fatal("still holds", held, "with", c.queuedBytes, "bytes queued")
		}
	}
	buf := make([]byte, 4096)
	for step := 0; len(got) < len(want); step++ {
		if step > 2000 {
			t.Fatal("stalled at", len(got))
		}
		if len(left) > 0 {
			n, err := client.WriteStream(id, left[:min(len(left), 3000)], len(left) <= 3000)
			if err != nil && !errors.Is(err, stream.ErrWouldBlock) {
				t.Fatal(err)
			}
			left = left[n:]
			if client.queuedBytes != 0 {
				queued++
				client.putSendBuffer(make([]byte, 0, maxCachedSendBufferSize))
				release(client)
			}
		}
		for _, pair := range [][2]*Conn{{client, server}, {server, client}} {
			for _, b := range drain(t, pair[0], now) {
				release(pair[0])
				if sent++; sent%7 == 0 {
					continue
				}
				if err := pair[1].HandleDatagram(b, now); err != nil {
					t.Fatal(err)
				}
				release(pair[1])
			}
		}
		for {
			n, err := server.ReadStream(id, buf)
			got = append(got, buf[:n]...)
			if n == 0 || err != nil {
				if err != nil && err != io.EOF && !errors.Is(err, stream.ErrWouldBlock) {
					t.Fatal(err)
				}
				break
			}
		}
		now = now.Add(20 * time.Millisecond)
		for _, c := range []*Conn{client, server} {
			if at := c.RecoveryDeadline(); !at.IsZero() && !now.Before(at) {
				if err := c.HandleTimeout(now); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if !bytes.Equal(got, want) {
		t.Fatal("the data changed")
	}
	if !untracked {
		t.Fatal("never released an emptied map of untracked packets")
	}
	if queued == 0 {
		t.Fatal("never released with data queued")
	}
}

// A queue's priority scan remembers its last item, which mustn't outlive its
// delivery on a quiet connection.
func TestReleaseSpareForgetsScannedItem(t *testing.T) {
	c, _, _ := batchTestPair(t, wire.Version1, true)
	s := c.batchPath().space
	id, err := c.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	writeQueued(t, c, id, make([]byte, 2*1392), false)
	c.prioritizeStreams(s)
	if s.uniformTail == nil {
		t.Fatal("a one-stream queue wasn't remembered")
	}
	queued := len(s.queue)
	c.releaseSpareStorage()
	if s.uniformTail != nil || len(s.queue) != queued {
		t.Fatal("remembered", s.uniformTail != nil, "queued", len(s.queue), "of", queued)
	}
}

// Both ends of a live connection give up their storage once it goes quiet,
// and carry data afterwards.
func TestUDPServerReleasesQuietConnections(t *testing.T) {
	pathMax := uint64(3)
	client, template := negotiatedPathPair(t, wire.Version1, &pathMax, &pathMax)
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
	ce, err := NewClientEndpoint(client, ss.LocalAddr().(*net.UDPAddr).AddrPort())
	if err != nil {
		t.Fatal(err)
	}
	cr, err := NewUDPServer(cs, ce)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cr.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	server, _, err := sr.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := cr.Wait(ctx, func(*ServerEndpoint) (bool, error) { return client.confirmed && client.multipath != nil, nil }); err != nil {
		t.Fatal(err)
	}
	transfer := func() {
		t.Helper()
		var id uint64
		left := bytes.Repeat([]byte("quiet"), 1000)
		total := len(left)
		if err := cr.WaitConn(ctx, client, func(*ServerEndpoint) (ready bool, err error) { id, err = client.OpenStream(false); return true, err }); err != nil {
			t.Fatal(err)
		}
		for len(left) > 0 {
			if err := cr.WaitConn(ctx, client, func(*ServerEndpoint) (bool, error) {
				n, err := client.WriteStream(id, left, true)
				left = left[n:]
				if errors.Is(err, stream.ErrWouldBlock) {
					err = nil
				}
				return n > 0, err
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := sr.WaitConn(ctx, server, func(*ServerEndpoint) (bool, error) {
			_, err := server.AcceptStream(false)
			if errors.Is(err, stream.ErrWouldBlock) {
				return false, nil
			}
			return true, err
		}); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 4096)
		for read := 0; read < total; {
			if err := sr.WaitConn(ctx, server, func(*ServerEndpoint) (bool, error) {
				n, err := server.ReadStream(id, buf)
				read += n
				if err == io.EOF || errors.Is(err, stream.ErrWouldBlock) {
					err = nil
				}
				return n > 0, err
			}); err != nil {
				t.Fatal(err, "after", read)
			}
		}
	}
	transfer()
	for _, end := range []struct {
		name  string
		owner *UDPServer
		c     *Conn
	}{{"client", cr, client}, {"server", sr, server}} {
		for {
			var held []string
			if err := end.owner.Do(ctx, func(*ServerEndpoint) error { held = spareStorage(end.c); return nil }); err != nil {
				t.Fatal(end.name, "still holds", held, err)
			}
			if len(held) == 0 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	// A packet the server rejects makes decoding storage too. It isn't
	// activity, but the storage goes.
	var cid []byte
	if err := sr.Do(ctx, func(*ServerEndpoint) error {
		for _, id := range server.localIDs.active {
			cid = clone(id.cid)
		}
		return nil
	}); err != nil || cid == nil {
		t.Fatal("no CID", err)
	}
	address := func(c *net.UDPConn) netip.AddrPort { return c.LocalAddr().(*net.UDPAddr).AddrPort() }
	var made []string
	active := false
	if err := sr.Do(ctx, func(*ServerEndpoint) error {
		sr.handleReceived(ctx, receivedUDP{local: address(ss), peer: address(cs), data: shortFor(cid)})
		made, active = spareStorage(server), server.quietActive
		return nil
	}); err != nil || len(made) == 0 || active {
		t.Fatal("after a rejected packet, storage", made, "active", active, err)
	}
	for held := made; len(held) != 0; time.Sleep(20 * time.Millisecond) {
		if err := sr.Do(ctx, func(*ServerEndpoint) error { held = spareStorage(server); return nil }); err != nil {
			t.Fatal("still holds", held, err)
		}
	}
	transfer()
	// The transfer has both watched again: closing mustn't leave them there.
	for _, owner := range []*UDPServer{cr, sr} {
		owner.Close()
	}
	if client.quietPlace != quietRemoved || server.quietPlace != quietRemoved {
		t.Fatal("a closed connection is still watched", client.quietPlace, server.quietPlace)
	}
}
