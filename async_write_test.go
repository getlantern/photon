package quic

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"time"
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

// The connection's staging is bounded across streams: with credit withheld,
// streams fill it, and a writer on another stream waits until CancelWrite on
// one of them releases room.
func TestConnectionStagingCap(t *testing.T) {
	c, _ := asyncPair(t, 4, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	streams := connStagingCap / streamStagingCap
	var full []*Stream
	for range streams {
		tx, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := stageBytes(tx, streamStagingCap); n != streamStagingCap || err != nil {
			t.Fatal(n, err)
		}
		full = append(full, tx)
	}
	// The first stream sent a few bytes on the connection's credit; top the
	// staging up to exactly the cap, so the waiter can stage nothing and only
	// a release of connection room can wake it.
	c.staging.mu.Lock()
	gap := connStagingCap - c.staging.staged
	c.staging.mu.Unlock()
	if gap > 0 {
		filler, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := stageBytes(filler, gap); n != gap || err != nil {
			t.Fatal(n, err)
		}
	}
	c.staging.mu.Lock()
	staged := c.staging.staged
	c.staging.mu.Unlock()
	if staged != connStagingCap {
		t.Fatal("connection staging not full", staged)
	}
	waiter, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := waiter.Write(make([]byte, 1024))
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatal("wrote past a full connection staging cap", err)
	case <-time.After(100 * time.Millisecond):
	}
	full[0].CancelWrite(1)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("CancelWrite on another stream did not release connection room")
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
	staged := bytes.Repeat([]byte("s"), 3*drainStreamTurn)
	if _, err := tx.Write(staged); err != nil {
		t.Fatal(err)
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
