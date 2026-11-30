package quic

import (
	"context"
	"errors"
	"io"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

// Opens from many goroutines at once claim dense IDs, each stream gets the ID
// the engine assigns, and every one reaches the peer with its bytes.
func TestConcurrentOpensClaimDenseIDs(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const n = 40
	ids := make(chan StreamID, n)
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			tx, err := c.OpenStreamSync(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			ids <- tx.StreamID()
			if _, err := tx.Write([]byte("x")); err != nil {
				t.Error(err)
			}
			if err := tx.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	close(ids)
	var got []int
	for id := range ids {
		got = append(got, int(id))
	}
	sort.Ints(got)
	for i, id := range got {
		if id != i*4 {
			t.Fatal("IDs aren't dense", got)
		}
	}
	for range n {
		rx, err := s.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if b, err := io.ReadAll(rx); err != nil || string(b) != "x" {
			t.Fatal(rx.StreamID(), string(b), err)
		}
	}
}

// An open at the peer's limit goes to the owner and parks there; the peer's
// next MAX_STREAMS completes it, and the opens after it claim again.
func TestOpenAtLimitFallsBackAndCompletes(t *testing.T) {
	c, s := readPair(t, &Config{MaxIncomingStreams: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.OpenStream(); !errors.As(err, new(*StreamLimitReachedError)) {
		t.Fatal("open beyond the limit", err)
	}
	second := make(chan *Stream, 1)
	go func() {
		tx, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Error(err)
		}
		second <- tx
	}()
	select {
	case <-second:
		t.Fatal("an open beyond the limit didn't wait")
	case <-time.After(50 * time.Millisecond):
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(rx); err != nil {
		t.Fatal(err)
	}
	rx.Close()
	tx := <-second
	if tx == nil || tx.StreamID() != 4 {
		t.Fatal("the parked open", tx)
	}
	// The peer's MAX_STREAMS raised the allowance with the limit.
	if got := c.raw.OpenableStreams(false); got != 2 {
		t.Fatal("allowance after MAX_STREAMS", got)
	}
	// The owner's open counted toward the claims: once the peer allows a
	// third stream, the next open claims ID 8 and its bytes arrive.
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	rx, err = s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(rx); err != nil {
		t.Fatal(err)
	}
	rx.Close()
	for c.raw.OpenableStreams(false) < 3 {
		if ctx.Err() != nil {
			t.Fatal("the third stream was never allowed")
		}
		time.Sleep(time.Millisecond)
	}
	third, err := c.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if third.StreamID() != 8 {
		t.Fatal("claimed", third.StreamID())
	}
	if _, err := third.Write([]byte("third")); err != nil {
		t.Fatal(err)
	}
	third.Close()
	rx, err = s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(rx); err != nil || string(b) != "third" {
		t.Fatal(rx.StreamID(), string(b), err)
	}
}

// A stream claimed during the owner's turn, after the owner created earlier
// claims, with bytes staged before the drain, is created by the drain and its
// bytes committed, not discarded as written to an unopened stream.
func TestDrainCreatesStreamClaimedDuringTurn(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var tx *Stream
	if err := c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
		h := c.claimOpen(false)
		if h == nil {
			return errors.New("no allowance")
		}
		tx = newStream(h)
		st := &c.staging
		st.mu.Lock()
		tx.st.buf = append(tx.st.buf, "staged"...)
		tx.st.finRequested = true
		st.markLocked(tx.SendStream)
		st.mu.Unlock()
		used, _, _, _ := c.drainStaged(drainStreamTurn)
		if used != len("staged") || tx.stagedPending() {
			return errors.New("the claimed stream's bytes weren't committed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := io.ReadAll(rx); err != nil || string(b) != "staged" {
		t.Fatal(string(b), err)
	}
}

// CancelRead right after an open, before anything was written, reaches the
// peer: the owner creates the stream before it runs the cancellation.
func TestCancelReadRightAfterOpen(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.CancelRead(9)
	if _, err := tx.Write([]byte("hi")); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-rx.SendStream.Context().Done():
	case <-ctx.Done():
		t.Fatal("STOP_SENDING never arrived")
	}
	var stream *StreamError
	if err := context.Cause(rx.SendStream.Context()); !errors.As(err, &stream) || stream.ErrorCode != 9 {
		t.Fatal(err)
	}
}

// A Read on a stream opened just as the connection ends returns the
// connection's error rather than waiting for an owner that has stopped.
func TestOpenAtConnectionEndDoesntHang(t *testing.T) {
	for range 20 {
		c, _ := readPair(t, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		done := make(chan error, 1)
		go func() {
			tx, err := c.OpenStreamSync(ctx)
			if err != nil {
				done <- err
				return
			}
			_, err = tx.Read(make([]byte, 1))
			done <- err
		}()
		c.CloseWithError(3, "bye")
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("a read after the connection closed succeeded")
			}
		case <-ctx.Done():
			t.Fatal("an open at the connection's end hung")
		}
		cancel()
	}
}

// An open within the allowance doesn't wait for the owner, and a Read on it
// waits for the owner to create the stream: with the owner held busy, the open
// returns and the Read blocks; once the owner runs, the peer's reply arrives.
func TestOpenWithoutOwner(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	busy, release := make(chan struct{}), make(chan struct{})
	go c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
		close(busy)
		<-release
		return nil
	})
	<-busy
	opened := make(chan *Stream, 1)
	go func() {
		tx, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Error(err)
		}
		opened <- tx
	}()
	var tx *Stream
	select {
	case tx = <-opened:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("an open within the allowance waited for the owner")
	}
	read := make(chan string, 1)
	go func() {
		b := make([]byte, 5)
		n, err := io.ReadFull(tx, b)
		if err != nil {
			t.Error(err)
		}
		read <- string(b[:n])
	}()
	if _, err := tx.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	close(release)
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rx.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if got := <-read; got != "hello" {
		t.Fatal(got)
	}
}

// A claimed stream the owner fails fails its reads with that error while the
// connection lives: the failure cancels the receive state the reads wait on.
func TestFailedClaimFailsReads(t *testing.T) {
	c, _ := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	read := make(chan error, 1)
	go func() {
		_, err := tx.Read(make([]byte, 1))
		read <- err
	}()
	time.Sleep(20 * time.Millisecond) // let the read wait
	failed := errors.New("claim failed")
	if err := c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
		tx.ReceiveStream.streamHandle.failClaimed(failed)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-read:
		if !errors.Is(err, failed) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("a read on a failed claim kept waiting")
	}
}

// A parked OpenStreamSync gets the slot the peer's MAX_STREAMS frees, ahead
// of opens racing for it: claims decline while an open is parked, so the
// owner's retry of the waiter, in the same turn as the frame, wins.
func TestParkedOpenWinsFreedSlot(t *testing.T) {
	for round := range 20 {
		c, s := readPair(t, &Config{MaxIncomingStreams: 1})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		first, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		parked := make(chan StreamID, 1)
		go func() {
			tx, err := c.OpenStreamSync(ctx)
			if err != nil {
				t.Error(err)
				parked <- 0
				return
			}
			parked <- tx.StreamID()
		}()
		for {
			o := &c.opens[0]
			o.mu.Lock()
			w := o.waiting
			o.mu.Unlock()
			if w == 1 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		// Opens racing for the slot from here on.
		stop := make(chan struct{})
		raced := make(chan StreamID, 1)
		go func() {
			for {
				select {
				case <-stop:
					raced <- 0
					return
				default:
				}
				if tx, err := c.OpenStream(); err == nil {
					raced <- tx.StreamID()
					return
				}
			}
		}()
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
		rx, err := s.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(rx); err != nil {
			t.Fatal(err)
		}
		rx.Close()
		if id := <-parked; id != 4 {
			t.Fatal("round", round, "the parked open got", id)
		}
		close(stop)
		if id := <-raced; id != 0 && id < 4 {
			t.Fatal("round", round, "a racing open got", id)
		}
		cancel()
	}
}

// A claim's nudge has the owner create the stream even with nothing written,
// and claims pending when the connection ends are failed and dropped, not
// retained with it.
func TestClaimsCreatedWithoutWritesAndDroppedAtEnd(t *testing.T) {
	c, _ := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for !tx.ReceiveStream.streamHandle.created() {
		if ctx.Err() != nil {
			t.Fatal("a claim with nothing written was never created")
		}
		time.Sleep(time.Millisecond)
	}
	// Claims made with the owner held busy, then the connection closed.
	busy, release := make(chan struct{}), make(chan struct{})
	go c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
		close(busy)
		<-release
		return nil
	})
	<-busy
	for range 3 {
		if _, err := c.OpenStream(); err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	c.CloseWithError(0, "")
	for {
		o := &c.opens[0]
		o.mu.Lock()
		n := len(o.pending)
		o.mu.Unlock()
		if n == 0 {
			return
		}
		if ctx.Err() != nil {
			t.Fatal("claims still pending after the connection ended:", n)
		}
		time.Sleep(time.Millisecond)
	}
}

// Claims waiting for a busy owner stop at maxPendingClaims; further opens go
// through the owner, which creates the pending ones first, so every open
// completes with dense IDs once the owner runs.
func TestPendingClaimsAreBounded(t *testing.T) {
	c, _ := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	busy, release := make(chan struct{}), make(chan struct{})
	go c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
		close(busy)
		<-release
		return nil
	})
	<-busy
	const n = maxPendingClaims + 20
	ids := make(chan StreamID, n)
	for range n {
		go func() {
			tx, err := c.OpenStream()
			if err != nil {
				t.Error(err)
				ids <- 1 << 62
				return
			}
			ids <- tx.StreamID()
		}()
	}
	pending := func() int {
		o := &c.opens[0]
		o.mu.Lock()
		defer o.mu.Unlock()
		return len(o.pending)
	}
	for pending() < maxPendingClaims {
		if ctx.Err() != nil {
			close(release)
			t.Fatal("claims never reached the bound", pending())
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	if got := pending(); got != maxPendingClaims {
		close(release)
		t.Fatal("pending claims", got)
	}
	close(release)
	var got []int
	for range n {
		got = append(got, int(<-ids))
	}
	sort.Ints(got)
	for i, id := range got {
		if id != i*4 {
			t.Fatal("IDs aren't dense", got)
		}
	}
}

// Claims still pending when the connection ends are failed and dropped even
// if the owner never runs again (dropClaims), and once the connection's
// context has ended no claim is made.
func TestClaimsDroppedWhenConnectionEnds(t *testing.T) {
	c, _ := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	busy, release := make(chan struct{}), make(chan struct{})
	go c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
		close(busy)
		<-release
		return nil
	})
	<-busy
	defer close(release)
	tx, err := c.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	gone := errors.New("connection gone")
	c.dropClaims(gone)
	if !tx.ReceiveStream.streamHandle.created() {
		t.Fatal("a dropped claim is still pending")
	}
	if _, err := tx.Read(make([]byte, 1)); !errors.Is(err, gone) {
		t.Fatal("a read on a dropped claim", err)
	}
	ended, stop := context.WithCancel(context.Background())
	stop()
	closed := &Conn{server: c.server, raw: c.raw, ctx: ended}
	if h := closed.claimOpen(false); h != nil {
		t.Fatal("claimed on an ended connection")
	}
}
