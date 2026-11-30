package quic

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

// asyncPair returns a connected client and the server's side of it, with the
// given receive windows on both ends (zero leaves the default).
func asyncPair(t *testing.T, streamWindow, connWindow uint64) (*Conn, *Conn) {
	t.Helper()
	ct, st := dialTLS(t)
	cfg := &Config{}
	if streamWindow != 0 {
		cfg.InitialStreamReceiveWindow, cfg.MaxStreamReceiveWindow = streamWindow, streamWindow
	}
	if connWindow != 0 {
		cfg.InitialConnectionReceiveWindow, cfg.MaxConnectionReceiveWindow = connWindow, connWindow
	}
	l, err := ListenAddr("127.0.0.1:0", st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := DialAddr(ctx, l.Addr().String(), ct, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.CloseWithError(0, "") })
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

// stageBytes writes n bytes in chunks small enough to be staged (below
// largeWrite), returning how many were accepted and the first error.
func stageBytes(tx *Stream, n int) (int, error) {
	chunk := make([]byte, largeWrite/2)
	total := 0
	for total < n {
		m, err := tx.Write(chunk[:min(len(chunk), n-total)])
		total += m
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// Write returns once the stream owns the bytes, not once credit lets them out:
// with a 4-byte window it stages the rest and returns at once, and the peer
// reads every byte once it grants more by reading.
func TestWriteStagesBeyondCredit(t *testing.T) {
	c, s := asyncPair(t, 4, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("abcdefgh"), 512) // 4 KiB, a thousand windows
	start := time.Now()
	if n, err := tx.Write(want); n != len(want) || err != nil {
		t.Fatal(n, err)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatal("Write waited for credit", elapsed)
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rx)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatal("peer read", len(got), err)
	}
	if err := tx.WaitAcknowledged(ctx); err != nil {
		t.Fatal(err)
	}
}

// Staging is bounded: a write larger than the stream's cap, which credit can't
// drain, waits for room and honours its deadline, returning what it staged.
// A write past its deadline stages nothing even with room.
func TestWriteDeadlineOnFullStaging(t *testing.T) {
	c, _ := asyncPair(t, 4, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
	n, err := stageBytes(tx, 2*streamStagingCap)
	if !errors.Is(err, os.ErrDeadlineExceeded) || n < streamStagingCap || n >= 2*streamStagingCap {
		t.Fatal("full staging", n, err)
	}
	// A stream with room: the expired deadline alone must refuse the write.
	fresh, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fresh.SetWriteDeadline(time.Now().Add(-time.Second))
	if n, err := fresh.Write([]byte("x")); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("expired deadline staged a byte", n, err)
	}
	c.staging.mu.Lock()
	pending := len(fresh.st.buf)
	c.staging.mu.Unlock()
	if pending != 0 {
		t.Fatal("expired write left bytes staged", pending)
	}
}

// Close ends Context at once, even while staged bytes wait for credit, and a
// Write after Close fails; WaitAcknowledged waits for the staged bytes and FIN
// rather than reporting them delivered.
func TestCloseWithStagedBytes(t *testing.T) {
	c, s := asyncPair(t, 4, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte("0123456789")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-tx.Context().Done():
	default:
		t.Fatal("Close left Context open while bytes were staged")
	}
	if !errors.Is(context.Cause(tx.Context()), ErrStreamClosed) {
		t.Fatal(context.Cause(tx.Context()))
	}
	if n, err := tx.Write([]byte("x")); n != 0 || !errors.Is(err, ErrStreamClosed) {
		t.Fatal("Write after Close", n, err)
	}
	early, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	if err := tx.WaitAcknowledged(early); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("WaitAcknowledged returned with bytes still staged", err)
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(rx); err != nil || string(got) != "0123456789" {
		t.Fatal(string(got), err)
	}
	if err := tx.WaitAcknowledged(ctx); err != nil {
		t.Fatal(err)
	}
}

// A failure after Write returned is reported by the next Write.
func TestWriteReportsLaterStopSending(t *testing.T) {
	c, s := asyncPair(t, 4, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte("0123456789")); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rx.CancelRead(7)
	<-tx.Context().Done()
	var stream *StreamError
	if _, err := tx.Write([]byte("more")); !errors.As(err, &stream) || stream.ErrorCode != 7 {
		t.Fatal("next Write after STOP_SENDING", err)
	}
}

// Streams the peer has stopped reading don't hold up one it reads: with more
// than a megabyte staged on starved streams, a stream with credit still stages
// and delivers without waiting. (A connection-wide staging cap would make it
// wait; there is none, by design.)
func TestStarvedStreamsDontBlockOthers(t *testing.T) {
	c, s := asyncPair(t, 16<<10, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range 20 { // 20 × 64 KiB staged; the peer reads none of it
		tx, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := stageBytes(tx, streamStagingCap); n != streamStagingCap || err != nil {
			t.Fatal(n, err)
		}
	}
	fresh, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fresh.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err := fresh.Write([]byte("not blocked")); err != nil {
		t.Fatal("a stream with credit waited on starved streams", err)
	}
	if err := fresh.Close(); err != nil {
		t.Fatal(err)
	}
	for {
		rx, err := s.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if rx.StreamID() != fresh.StreamID() {
			continue
		}
		got, err := io.ReadAll(rx)
		if err != nil || string(got) != "not blocked" {
			t.Fatal(string(got), err)
		}
		return
	}
}

// CancelWrite wakes a writer waiting for room on the same stream, with the
// cancellation as its error.
func TestCancelWriteWakesWaitingWriter(t *testing.T) {
	c, _ := asyncPair(t, 4, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := stageBytes(tx, 2*streamStagingCap)
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	tx.CancelWrite(3)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancelled writer reported success")
		}
	case <-ctx.Done():
		t.Fatal("CancelWrite left a writer waiting for room")
	}
}

// TryWriteAll goes behind staged bytes: with bytes staged that credit holds,
// it reports ErrWouldBlock rather than commit ahead of them.
func TestTryWriteAllBehindStagedBytes(t *testing.T) {
	c, _ := asyncPair(t, 4, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte("0123456789")); err != nil {
		t.Fatal(err)
	}
	if err := tx.TryWriteAll([]byte("x")); !errors.Is(err, ErrWouldBlock) {
		t.Fatal("TryWriteAll overtook staged bytes", err)
	}
}

// WriteWithLimit goes behind staged bytes: the peer reads them in order, even
// when more is staged than one owner turn drains, so staged bytes remain when
// WriteWithLimit reaches the owner.
func TestWriteWithLimitKeepsOrder(t *testing.T) {
	c, s := asyncPair(t, 0, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	staged := bytes.Repeat([]byte("s"), drainStreamTurn+drainStreamTurn/2) // more than one turn, under the cap
	for rest := staged; len(rest) > 0; {
		n, err := tx.Write(rest[:min(len(rest), largeWrite/2)])
		if err != nil {
			t.Fatal(err)
		}
		rest = rest[n:]
	}
	done := make(chan error, 1)
	go func() {
		_, err := tx.WriteWithLimit([]byte("limited"), func(n int) int { return n })
		if err == nil {
			err = tx.Close()
		}
		done <- err
	}()
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rx)
	if err != nil || !bytes.Equal(got, append(staged, "limited"...)) {
		t.Fatal("out of order", len(got), err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// More small writes than the stream's staging cap holds complete in order:
// each waits for room only after nudging the owner, which drains as they wait.
func TestWriteLargerThanStagingCap(t *testing.T) {
	c, s := asyncPair(t, 0, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("0123456789abcdef"), 4*streamStagingCap/16)
	done := make(chan error, 1)
	go func() {
		var err error
		for rest := want; len(rest) > 0 && err == nil; {
			var n int
			n, err = tx.Write(rest[:min(len(rest), largeWrite/2)])
			rest = rest[n:]
		}
		if err == nil {
			err = tx.Close()
		}
		done <- err
	}()
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rx)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatal("peer read", len(got), err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Close sends FIN even when every staged byte has already been drained, so
// nothing else marks the stream for the owner.
func TestCloseAfterStagingDrained(t *testing.T) {
	c, s := asyncPair(t, 0, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(rx, buf); err != nil {
		t.Fatal(err)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	if n, err := rx.Read(buf); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatal("FIN after drained staging", n, err)
	}
}

// A large write commits directly, without staging, but behind bytes already
// staged: the peer reads both in order.
func TestLargeWriteBehindStagedBytes(t *testing.T) {
	c, s := asyncPair(t, 0, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	small := bytes.Repeat([]byte("s"), 3*drainStreamTurn/4)
	large := bytes.Repeat([]byte("L"), 4*largeWrite)
	done := make(chan error, 1)
	go func() {
		for _, w := range [][]byte{small, small, large} {
			if _, err := tx.Write(w); err != nil {
				done <- err
				return
			}
		}
		done <- tx.Close()
	}()
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rx)
	want := append(append(append([]byte{}, small...), small...), large...)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatal("large write out of order", len(got), err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// SetReliableBoundary returns without waiting for staged bytes, which credit
// holds with no deadline to end a wait, and Close's FIN still follows them:
// the peer reads every byte, then EOF.
func TestReliableBoundaryWithStagedBytes(t *testing.T) {
	c, s := asyncPair(t, 4, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("r"), 100)
	if _, err := tx.Write(want); err != nil {
		t.Fatal(err)
	}
	returned := make(chan struct{})
	go func() {
		tx.SetReliableBoundary()
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("SetReliableBoundary waited for credit")
	}
	if !tx.stagedPending() {
		t.Fatal("test needs bytes still staged after the boundary")
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	read := make(chan []byte, 1)
	go func() {
		got, _ := io.ReadAll(rx)
		read <- got
	}()
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	if got := <-read; !bytes.Equal(got, want) {
		t.Fatal("Close's FIN went ahead of staged bytes", len(got))
	}
}

// When the connection ends with bytes still staged, WaitAcknowledged reports
// the connection's end at once rather than waiting on staging that can never
// drain, and the connection releases every staged buffer.
func TestConnectionEndReleasesStaging(t *testing.T) {
	c, s := asyncPair(t, 4, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var streams []*Stream
	for range 3 {
		tx, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stageBytes(tx, 10<<10); err != nil {
			t.Fatal(err)
		}
		streams = append(streams, tx)
	}
	if err := streams[0].Close(); err != nil {
		t.Fatal(err)
	}
	s.CloseWithError(9, "bye")
	wait, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	err := streams[0].WaitAcknowledged(wait)
	var appErr *ApplicationError
	if !errors.As(err, &appErr) || appErr.ErrorCode != 9 {
		t.Fatal("WaitAcknowledged after the connection ended", err)
	}
	for deadline := time.Now().Add(2 * time.Second); ; {
		c.staging.mu.Lock()
		held := len(c.staging.queue)
		for _, tx := range streams {
			if tx.st.buf != nil || tx.st.finRequested {
				held++
			}
		}
		c.staging.mu.Unlock()
		if held == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("staging retained after the connection ended", held)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The same on a listener's shared runtime when the peer just goes silent: the
// idle timeout removes the connection with no packet to report it, and the
// staged bytes are still released and WaitAcknowledged reports the timeout.
func TestIdleTimeoutReleasesStaging(t *testing.T) {
	ct, st := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", st, &Config{MaxIdleTimeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := DialAddr(ctx, l.Addr().String(), ct, &Config{InitialStreamReceiveWindow: 4, MaxStreamReceiveWindow: 4, MaxIdleTimeout: 300 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := server.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stageBytes(tx, 10<<10); err != nil {
		t.Fatal(err)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	// Silence the client without a CONNECTION_CLOSE: stop its runtime.
	time.Sleep(50 * time.Millisecond)
	client.server.Close()
	wait, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	start := time.Now()
	var idle *IdleTimeoutError
	if err := tx.WaitAcknowledged(wait); !errors.As(err, &idle) {
		t.Fatal("WaitAcknowledged after the idle timeout", err, time.Since(start))
	}
	for deadline := time.Now().Add(2 * time.Second); ; {
		server.staging.mu.Lock()
		held := len(server.staging.queue)
		if tx.st.buf != nil || tx.st.finRequested {
			held++
		}
		server.staging.mu.Unlock()
		if held == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("staging retained after the idle timeout", held)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Ending the runtime itself releases staging: a dedicated client's runtime
// shut down, and a listener closed, both with streams' bytes still staged.
func TestRuntimeShutdownReleasesStaging(t *testing.T) {
	for _, tc := range []struct {
		name   string
		client bool
	}{{"dedicated client", true}, {"listener", false}} {
		t.Run(tc.name, func(t *testing.T) {
			ct, st := dialTLS(t)
			cfg := &Config{InitialStreamReceiveWindow: 4, MaxStreamReceiveWindow: 4}
			l, err := ListenAddr("127.0.0.1:0", st, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { l.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, err := DialAddr(ctx, l.Addr().String(), ct, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { c.CloseWithError(0, "") })
			s, err := l.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			writer := s
			if tc.client {
				writer = c
			}
			var streams []*Stream
			for range 2 {
				tx, err := writer.OpenStreamSync(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := stageBytes(tx, 10<<10); err != nil {
					t.Fatal(err)
				}
				streams = append(streams, tx)
			}
			if tc.client {
				c.server.Close()
			} else {
				l.Close()
			}
			for deadline := time.Now().Add(2 * time.Second); ; {
				writer.staging.mu.Lock()
				held := len(writer.staging.queue)
				for _, tx := range streams {
					if tx.st.buf != nil || tx.st.finRequested {
						held++
					}
				}
				writer.staging.mu.Unlock()
				if held == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("staging retained after the runtime ended", held)
				}
				time.Sleep(10 * time.Millisecond)
			}
		})
	}
}

// A writer that checked the stream before the connection's last drain, and
// stages after it, would leave bytes nothing discards. Once that drain has
// run, Write and Close stage nothing and report the end. (The flag is set by
// hand: the real interleaving is a narrow race.)
func TestNoStagingAfterLastDrain(t *testing.T) {
	c, _ := asyncPair(t, 4, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c.staging.mu.Lock()
	c.staging.ended = true
	c.staging.mu.Unlock()
	if n, err := tx.Write([]byte("late")); n != 0 || err == nil {
		t.Fatal("Write after the last drain", n, err)
	}
	if err := tx.Close(); err == nil {
		t.Fatal("Close after the last drain succeeded")
	}
	c.staging.mu.Lock()
	defer c.staging.mu.Unlock()
	if tx.st.buf != nil || tx.st.finRequested || len(c.staging.queue) != 0 {
		t.Fatal("staged after the last drain")
	}
}

// fairPair connects a client to a listener whose connection receive window is
// window bytes, without growth; the client writes, the peer reads.
func fairPair(t *testing.T, window uint64) (*Conn, *Conn) {
	t.Helper()
	ct, st := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", st, &Config{InitialConnectionReceiveWindow: window, MaxConnectionReceiveWindow: window})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := DialAddr(ctx, l.Addr().String(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.CloseWithError(0, "") })
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

// drainNow runs c's drain on its owner, as a nudge would.
func drainNow(t *testing.T, c *Conn) {
	t.Helper()
	if err := c.server.DoConn(context.Background(), c.raw, func(*transport.ServerEndpoint) error {
		c.drainStaged(256 << 10)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// readStream accepts the peer's next uni stream and reads n bytes of it.
func readStream(t *testing.T, ctx context.Context, s *Conn, n int, what string) *ReceiveStream {
	t.Helper()
	rx, err := s.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal("accept", what, err)
	}
	rx.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.ReadFull(rx, make([]byte, n)); err != nil {
		t.Fatal("read", what, err)
	}
	return rx
}

// A stream blocked on connection credit keeps its turn against streams
// written after it: credit the peer returns goes to the stream that waited
// longest. S0 takes the whole 100-byte window; A, B and C then each stage 30
// bytes, a drain running after each write. The peer reads 50 bytes of S0,
// returning 50 bytes of credit, and must then be able to read all of A.
func TestParkedStreamsKeepTheirTurn(t *testing.T) {
	c, s := fairPair(t, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i, size := range []int{100, 30, 30, 30} {
		tx, err := c.OpenUniStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Write(bytes.Repeat([]byte{byte('a' + i)}, size)); err != nil {
			t.Fatal(err)
		}
		drainNow(t, c)
	}
	readStream(t, ctx, s, 50, "S0")
	readStream(t, ctx, s, 30, "A, the stream that waited longest")
}

// A stream cut short by its turn keeps its place ahead of streams that got
// less: with the owner held busy, A and then B each stage 64 KiB, so one
// drain finds both. Through a 40 KiB connection window, A commits its 32 KiB
// turn and B the 8 KiB left. The peer reads A in order, and the credit that
// frees must reach A, not B, or the read waits for good.
func TestTurnLimitedStreamKeepsItsPlace(t *testing.T) {
	c, s := fairPair(t, 40<<10)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	hold, release := make(chan struct{}), make(chan struct{})
	// Released on every path: a failed Write must not leave the owner held,
	// or cleanup's CloseWithError would wait on it for good.
	var once sync.Once
	unhold := func() { once.Do(func() { close(release) }) }
	defer unhold()
	held := make(chan error, 1)
	go func() {
		held <- c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
			close(hold)
			<-release
			return nil
		})
	}()
	// DoConn may fail without running its callback: don't wait on hold then.
	select {
	case <-hold:
	case err := <-held:
		t.Fatal("holding the owner", err)
	case <-ctx.Done():
		t.Fatal("holding the owner", ctx.Err())
	}
	chunk := make([]byte, 2<<10)
	for _, tx := range []*SendStream{a, b} {
		for range 32 {
			if _, err := tx.Write(chunk); err != nil {
				t.Fatal(err)
			}
		}
	}
	unhold()
	readStream(t, ctx, s, 64<<10, "A")
	readStream(t, ctx, s, 64<<10, "B")
}

// A drained stream leaves the staging queue's array too, not just its
// length, so the queue doesn't keep a finished stream reachable.
func TestFinishedStreamsLeaveTheQueue(t *testing.T) {
	c, _ := fairPair(t, 1<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte("done")); err != nil {
		t.Fatal(err)
	}
	drainNow(t, c)
	c.staging.mu.Lock()
	defer c.staging.mu.Unlock()
	queue := c.staging.queue
	for _, s := range queue[:cap(queue)] {
		if s != nil {
			t.Fatal("a finished stream stayed in the queue's array")
		}
	}
}
