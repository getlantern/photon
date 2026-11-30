package quic

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/transport"
)

// prefixWindow is the server's stream window for tests that need a staged
// prefix delivered after CancelWrite. A 300-byte header still stages behind
// it, yet arrives in a few credit round trips; a 4-byte window takes 75,
// which on a starved CPU add up to the 3 PTO reset-pending timeout, and the
// reset rightly gives up the rest.
const prefixWindow = 128

// partialResetPair is asyncPair with partial reset negotiated as given: the
// server's small stream window keeps a client's writes staged.
func partialResetPair(t *testing.T, partial bool, window uint64) (*Conn, *Conn) {
	t.Helper()
	ct, st := dialTLS(t)
	cfg := &Config{InitialStreamReceiveWindow: window, MaxStreamReceiveWindow: window, EnableStreamResetPartialDelivery: partial}
	l, err := ListenAddr("127.0.0.1:0", st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := DialAddr(ctx, l.Addr().String(), ct, &Config{EnableStreamResetPartialDelivery: partial})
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

// readReset reads rx to its end and requires a reset with code.
func readReset(t *testing.T, rx *Stream, code StreamErrorCode) []byte {
	t.Helper()
	rx.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := io.ReadAll(rx)
	var reset *StreamError
	if !errors.As(err, &reset) || reset.ErrorCode != code {
		t.Fatal("reset", err, len(got))
	}
	return got
}

// staged reports whether tx still holds staging, of any kind.
func staged(tx *Stream) bool {
	st := &tx.SendStream.conn.staging
	st.mu.Lock()
	defer st.mu.Unlock()
	return tx.st.buf != nil || tx.pendingLocked() || tx.st.reset != nil
}

// Write(header); SetReliableBoundary(); Write(body), all still staged, then
// CancelWrite: the reset protects the header and not the body. CancelWrite
// returns at once and ends sending, although the header waits for credit.
func TestReliableBoundaryBetweenStagedWrites(t *testing.T) {
	c, s := partialResetPair(t, true, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	header := bytes.Repeat([]byte("h"), 300)
	body := bytes.Repeat([]byte("b"), 300)
	if _, err := tx.Write(header); err != nil {
		t.Fatal(err)
	}
	tx.SetReliableBoundary()
	if _, err := tx.Write(body); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	tx.CancelWrite(5)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatal("CancelWrite waited for the prefix", elapsed)
	}
	if !tx.resetPending() {
		t.Fatal("test needs the header still staged at CancelWrite")
	}
	var ended *StreamError
	if _, err := tx.Write([]byte("late")); !errors.As(err, &ended) || ended.ErrorCode != 5 {
		t.Fatal("Write after CancelWrite", err)
	}
	if cause := context.Cause(tx.Context()); !errors.As(cause, &ended) || ended.ErrorCode != 5 {
		t.Fatal("send context after CancelWrite", cause)
	}
	// The synchronous paths fail at once too, without waiting for the reset.
	if _, err := tx.Write(make([]byte, largeWrite)); !errors.As(err, &ended) || ended.ErrorCode != 5 {
		t.Fatal("large Write after CancelWrite", err)
	}
	if err := tx.TryWriteAll([]byte("x")); !errors.As(err, &ended) || ended.ErrorCode != 5 {
		t.Fatal("TryWriteAll after CancelWrite", err)
	}
	if !tx.resetPending() {
		t.Fatal("a write after CancelWrite waited for the reset")
	}
	tx.SetReliableBoundary() // frozen: must not cover anything more
	tx.CancelWrite(99)       // the first cancellation stands
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := readReset(t, rx, 5); !bytes.Equal(got, header) {
		t.Fatal("reliable prefix", len(got), bytes.Count(got, []byte("b")))
	}
	if err := tx.WaitAcknowledged(ctx); !errors.As(err, &ended) || ended.ErrorCode != 5 {
		t.Fatal("WaitAcknowledged", err)
	}
	if staged(tx) {
		t.Fatal("staging retained after the reset")
	}
}

// A peer that withholds credit gets the reset after 3 PTOs anyway, with only
// the committed bytes protected, although the connection is idle meanwhile.
func TestResetPendingTimeout(t *testing.T) {
	c, s := partialResetPair(t, true, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	header := bytes.Repeat([]byte("h"), 300)
	if _, err := tx.Write(header); err != nil {
		t.Fatal(err)
	}
	tx.SetReliableBoundary()
	tx.CancelWrite(6)
	if !tx.resetPending() {
		t.Fatal("test needs the header still staged at CancelWrite")
	}
	wait, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	var ended *StreamError
	began := time.Now()
	if err := tx.WaitAcknowledged(wait); !errors.As(err, &ended) || ended.ErrorCode != 6 {
		t.Fatal("WaitAcknowledged while the peer withholds credit", err)
	}
	// 3 PTOs on loopback is about 80 ms. This bound only checks liveness:
	// scheduling on a loaded machine stretches it, so the wakeup itself is
	// checked without timing in internal/transport
	// (TestDrainWakeJoinsDeadlineAndFires).
	if elapsed := time.Since(began); elapsed > 4*time.Second {
		t.Fatal("the reset waited far beyond its timeout", elapsed)
	}
	if staged(tx) {
		t.Fatal("staging retained after the timeout")
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := readReset(t, rx, 6)
	if len(got) >= len(header) || !bytes.Equal(got, header[:len(got)]) {
		t.Fatal("the reset after the timeout protected", len(got))
	}
}

// The peer's STOP_SENDING while a reset is pending abandons the prefix: the
// stream resets at once and releases its staging.
func TestStopSendingDuringResetPending(t *testing.T) {
	c, s := partialResetPair(t, true, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write(bytes.Repeat([]byte("h"), 300)); err != nil {
		t.Fatal(err)
	}
	tx.SetReliableBoundary()
	tx.CancelWrite(5)
	if !tx.resetPending() {
		t.Fatal("test needs the header still staged at CancelWrite")
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rx.CancelRead(9)
	wait, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	// STOP_SENDING's code, not CancelWrite's, which the 3 PTO timeout would
	// have sent.
	var ended *StreamError
	if err := tx.WaitAcknowledged(wait); !errors.As(err, &ended) || ended.ErrorCode != 9 {
		t.Fatal("WaitAcknowledged after STOP_SENDING", err)
	}
	// Every write path still reports the caller's own cancellation; only
	// WaitAcknowledged reports how delivery ended.
	for name, write := range map[string]func() error{
		"Write":       func() error { _, err := tx.Write([]byte("x")); return err },
		"large Write": func() error { _, err := tx.Write(make([]byte, largeWrite)); return err },
		"TryWriteAll": func() error { return tx.TryWriteAll([]byte("x")) },
		"Close":       tx.Close,
	} {
		if err := write(); !errors.As(err, &ended) || ended.ErrorCode != 5 || ended.Remote {
			t.Fatal(name, "after STOP_SENDING superseded CancelWrite", err)
		}
	}
	if staged(tx) {
		t.Fatal("staging retained after STOP_SENDING")
	}
}

// Without partial reset, CancelWrite discards staging and resets at once, as
// before: nothing waits for credit before an ordinary reset.
func TestCancelWriteWithoutPartialReset(t *testing.T) {
	c, s := partialResetPair(t, false, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write(bytes.Repeat([]byte("h"), 300)); err != nil {
		t.Fatal(err)
	}
	tx.SetReliableBoundary()
	tx.CancelWrite(5)
	if tx.resetPending() || staged(tx) {
		t.Fatal("CancelWrite kept staging for a peer without partial reset")
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	readReset(t, rx, 5)
}

// A boundary over bytes already committed, which the owner may not have set
// in the engine yet, still protects them when CancelWrite follows at once.
func TestCancelWriteRightAfterBoundary(t *testing.T) {
	ct, st := dialTLS(t)
	cfg := &Config{EnableStreamResetPartialDelivery: true}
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
	for range 20 {
		tx, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		want := bytes.Repeat([]byte("p"), 200)
		if _, err := tx.Write(want); err != nil {
			t.Fatal(err)
		}
		tx.SetReliableBoundary()
		tx.CancelWrite(4)
		rx, err := s.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := readReset(t, rx, 4); !bytes.Equal(got, want) {
			t.Fatal("prefix lost", len(got))
		}
	}
}

// A boundary that a commit could carry past (301 bytes, credit granted 4 at a
// time) stops that commit exactly there: the boundary is applied, the rest is
// committed after it, and the stream completes.
func TestBoundaryInsideOneCommit(t *testing.T) {
	c, s := partialResetPair(t, true, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	header := bytes.Repeat([]byte("h"), 301)
	body := bytes.Repeat([]byte("b"), 300)
	if _, err := tx.Write(header); err != nil {
		t.Fatal(err)
	}
	tx.SetReliableBoundary()
	if _, err := tx.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rx.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := io.ReadAll(rx)
	if err != nil || !bytes.Equal(got, append(header, body...)) {
		t.Fatal("read", len(got), err)
	}
	if err := tx.WaitAcknowledged(ctx); err != nil {
		t.Fatal("WaitAcknowledged", err)
	}
	if staged(tx) {
		t.Fatal("staging retained after the stream completed")
	}
}

// A Write or Close racing CancelWrite, between its recording the reset and
// ending the send context, stages nothing past the truncated prefix and
// reports the cancellation. (The reset is recorded by hand: the window is
// narrow.)
func TestNoStagingPastPendingReset(t *testing.T) {
	c, _ := partialResetPair(t, true, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st := &tx.SendStream.conn.staging
	st.mu.Lock()
	tx.st.reset = &pendingReset{code: 5}
	st.mu.Unlock()
	t.Cleanup(func() {
		st.mu.Lock()
		tx.st.reset = nil
		st.mu.Unlock()
	})
	var ended *StreamError
	if n, err := tx.Write([]byte("late")); n != 0 || !errors.As(err, &ended) || ended.ErrorCode != 5 {
		t.Fatal("Write racing CancelWrite", n, err)
	}
	if err := tx.Close(); !errors.As(err, &ended) || ended.ErrorCode != 5 {
		t.Fatal("Close racing CancelWrite", err)
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if tx.st.buf != nil || tx.st.finRequested {
		t.Fatal("staged past a pending reset")
	}
}

// A drain that only applies a boundary, committing nothing, reports the
// change, so a WaitAcknowledged parked on the connection wakes for it.
func TestBoundaryOnlyDrainReportsChange(t *testing.T) {
	c, _ := partialResetPair(t, true, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	st := &c.staging
	st.mu.Lock()
	tx.st.hasBoundary = true // nothing staged: the boundary covers committed bytes
	st.markDirtyLocked(tx.SendStream)
	st.mu.Unlock()
	var used int
	var changed bool
	if err := c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
		used, _, _, changed = c.drainStaged(drainStreamTurn)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if used != 0 || !changed || tx.stagedPending() {
		t.Fatal("boundary-only drain", used, changed, tx.stagedPending())
	}
}

// resetPending reports whether a CancelWrite is waiting for s's prefix.
func (s *SendStream) resetPending() bool {
	st := &s.conn.staging
	st.mu.Lock()
	defer st.mu.Unlock()
	return s.st.reset != nil
}

// Once the engine has released a stream whose pending reset STOP_SENDING
// superseded, the synchronous write paths still report the caller's own
// cancellation rather than the peer's code the engine recorded. A
// unidirectional stream, so the reset's acknowledgment releases it.
func TestWritesAfterSupersededResetReleased(t *testing.T) {
	c, s := partialResetPair(t, true, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write(bytes.Repeat([]byte("h"), 300)); err != nil {
		t.Fatal(err)
	}
	tx.SetReliableBoundary()
	tx.CancelWrite(5)
	if !tx.resetPending() {
		t.Fatal("test needs the header still staged at CancelWrite")
	}
	rx, err := s.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rx.CancelRead(9)
	for released := false; !released; {
		if err := c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
			released = tx.released
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if ctx.Err() != nil {
			t.Fatal("stream never released")
		}
		time.Sleep(5 * time.Millisecond)
	}
	var ended *StreamError
	for name, write := range map[string]func() error{
		"large Write": func() error { _, err := tx.Write(make([]byte, largeWrite)); return err },
		"TryWriteAll": func() error { return tx.TryWriteAll([]byte("x")) },
	} {
		if err := write(); !errors.As(err, &ended) || ended.ErrorCode != 5 || ended.Remote {
			t.Fatal(name, "after STOP_SENDING superseded CancelWrite", err)
		}
	}
}

// A cancellation code QUIC can't carry cancels nothing: staging keeps its
// prefix, sending goes on, and the stream still completes.
func TestCancelWriteOutOfRangeCode(t *testing.T) {
	c, s := partialResetPair(t, true, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	header := bytes.Repeat([]byte("h"), 300)
	if _, err := tx.Write(header); err != nil {
		t.Fatal(err)
	}
	tx.SetReliableBoundary()
	tx.CancelWrite(1 << 62)
	if tx.resetPending() || tx.Context().Err() != nil {
		t.Fatal("an out-of-range code cancelled", context.Cause(tx.Context()))
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rx.SetReadDeadline(time.Now().Add(5 * time.Second))
	if got, err := io.ReadAll(rx); err != nil || !bytes.Equal(got, header) {
		t.Fatal("read", len(got), err)
	}
}

// Close doesn't end the right to a boundary: Write(header); Close();
// SetReliableBoundary(); CancelWrite() still protects the header, as before
// staging and as quic-go does, until the stream completes.
func TestReliableBoundaryAfterClose(t *testing.T) {
	c, s := partialResetPair(t, true, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	header := bytes.Repeat([]byte("h"), 300)
	if _, err := tx.Write(header); err != nil {
		t.Fatal(err)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}
	tx.SetReliableBoundary()
	tx.CancelWrite(5)
	if !tx.resetPending() {
		t.Fatal("test needs the header still staged at CancelWrite")
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := readReset(t, rx, 5); !bytes.Equal(got, header) {
		t.Fatal("reliable prefix after Close", len(got))
	}
}

// The reset-pending clock counts only time blocked on the peer's credit. Fed
// chosen times on the owner: it starts when credit blocks, pauses for a long
// stretch blocked on something else (as on local queue room), resumes without
// counting that stretch, and expires once credit-blocked time reaches the
// limit, issuing the reset. Assertions on the owner return errors: t.Fatal
// must run on the test's goroutine.
func TestResetPendingClockPauses(t *testing.T) {
	c, s := partialResetPair(t, true, prefixWindow)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write(bytes.Repeat([]byte("h"), 300)); err != nil {
		t.Fatal(err)
	}
	tx.SetReliableBoundary()
	tx.CancelWrite(5)
	if err := c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
		st := &c.staging
		st.mu.Lock()
		r := tx.st.reset
		st.mu.Unlock()
		if r == nil {
			return errors.New(fmt.Sprint("test needs the reset still pending"))
		}
		if !c.raw.StreamCreditBlocked(tx.SendStream.id) {
			return errors.New(fmt.Sprint("test needs the prefix blocked on credit"))
		}
		r.blocked, r.since = 0, time.Time{} // drains so far ran on real time
		limit := c.raw.ResetPendingTimeout()
		t0 := time.Now()
		clock := t0
		if wake := c.timeResetPending(tx.SendStream, &clock, true); !wake.Equal(t0.Add(limit)) {
			return errors.New(fmt.Sprint("clock did not start on credit", wake.Sub(t0), limit))
		}
		clock = t0.Add(limit / 2)
		if wake := c.timeResetPending(tx.SendStream, &clock, false); !wake.IsZero() || r.blocked != limit/2 || !r.since.IsZero() {
			return errors.New(fmt.Sprint("clock did not pause", wake, r.blocked, r.since))
		}
		clock = t0.Add(10 * limit) // a long stretch blocked on something else
		if wake := c.timeResetPending(tx.SendStream, &clock, true); !wake.Equal(clock.Add(limit - limit/2)) {
			return errors.New(fmt.Sprint("the paused stretch counted", wake.Sub(clock)))
		}
		clock = clock.Add(limit - limit/2)
		if wake := c.timeResetPending(tx.SendStream, &clock, true); !wake.IsZero() {
			return errors.New(fmt.Sprint("clock did not expire", wake))
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		if tx.st.reset != nil || tx.pendingLocked() {
			return errors.New(fmt.Sprint("expiry left the reset pending"))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	readReset(t, rx, 5)
}

// After Close the FIN can be committed and not yet acknowledged; a boundary
// set then, and a CancelWrite that reaches the owner before the boundary is
// applied, still protect every byte before it: the reset carries them all as
// its reliable size, and the peer reads the whole header.
func TestReliableBoundaryAfterCommittedFIN(t *testing.T) {
	ct, st := dialTLS(t)
	cfg := &Config{EnableStreamResetPartialDelivery: true}
	l, err := ListenAddr("127.0.0.1:0", st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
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
	finCommitted, checked := 0, 0
	for range 40 {
		tx, err := c.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		header := bytes.Repeat([]byte("h"), 200)
		if _, err := tx.Write(header); err != nil {
			t.Fatal(err)
		}
		if err := tx.Close(); err != nil {
			t.Fatal(err)
		}
		// Let the owner commit the header and FIN, usually before the peer
		// acknowledges them.
		if err := c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
			c.drainStream(tx.SendStream, drainStreamTurn)
			if c.raw.SendError(tx.SendStream.id) != nil {
				finCommitted++
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		// SetReliableBoundary, with CancelWrite reaching the owner before
		// its nudge does: the boundary is pending, unapplied, at CancelWrite.
		stg := &c.staging
		stg.mu.Lock()
		tx.st.boundary, tx.st.hasBoundary = len(tx.st.buf), true
		stg.mu.Unlock()
		tx.CancelWrite(4)
		// On loopback the peer usually holds every byte and the FIN before the
		// reset arrives, so it reads them whatever the reset protects: check
		// the reliable size the reset carries. If the peer acknowledged the
		// FIN first, the stream is complete, the engine rightly ignores the
		// boundary, and no reset goes out: the reader sees EOF.
		var boundary uint64
		var known bool
		if err := c.server.DoConn(ctx, c.raw, func(*transport.ServerEndpoint) error {
			boundary, known = c.raw.ReliableBoundary(tx.SendStream.id)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		rx, err := s.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		rx.SetReadDeadline(time.Now().Add(5 * time.Second))
		got, err := io.ReadAll(rx)
		var reset *StreamError
		if (err != nil && (!errors.As(err, &reset) || reset.ErrorCode != 4)) || !bytes.Equal(got, header) {
			t.Fatal("header after a boundary over a committed FIN", len(got), err)
		}
		if err != nil && known {
			checked++
			if boundary != uint64(len(header)) {
				t.Errorf("the reset protects %d bytes, want %d", boundary, len(header))
			}
		}
	}
	if finCommitted == 0 || checked == 0 {
		t.Fatal("no round reset a stream whose FIN was committed", finCommitted, checked)
	}
}
