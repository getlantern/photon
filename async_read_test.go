package quic

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"
)

// readPair connects a client to a listener whose config is server; the client
// writes, the server reads.
func readPair(t *testing.T, server *Config) (client, peer *Conn) {
	t.Helper()
	ct, st := dialTLS(t)
	l, err := ListenAddr("127.0.0.1:0", st, server)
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

// Streams that each stay below their own credit threshold still owe the peer
// connection credit together: reading 30 bytes from each of six streams,
// through a 100-byte connection window with ample stream windows and no FIN,
// completes only if those reads ask the owner for MAX_DATA.
func TestSubThresholdStreamsGrantConnectionCredit(t *testing.T) {
	c, s := readPair(t, &Config{InitialConnectionReceiveWindow: 100, MaxConnectionReceiveWindow: 100})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const streams, each = 6, 30
	go func() {
		for i := range streams {
			tx, err := c.OpenUniStreamSync(ctx)
			if err != nil {
				return
			}
			if _, err := tx.Write(bytes.Repeat([]byte{byte('a' + i)}, each)); err != nil {
				return
			}
		}
	}()
	for i := range streams {
		rx, err := s.AcceptUniStream(ctx)
		if err != nil {
			t.Fatal("accept", i, err)
		}
		got := make([]byte, each)
		if _, err := io.ReadFull(rx, got); err != nil {
			t.Fatal("read", i, err)
		}
		if !bytes.Equal(got, bytes.Repeat([]byte{byte('a' + i)}, each)) {
			t.Fatal("stream", i, got)
		}
	}
}

// One stream read past its window owes the peer stream credit: 3,000 bytes
// through a 100-byte stream window, with no FIN until the end.
func TestReadsGrantStreamCredit(t *testing.T) {
	c, s := readPair(t, &Config{InitialStreamReceiveWindow: 100, MaxStreamReceiveWindow: 100})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	want := bytes.Repeat([]byte("0123456789"), 300)
	go func() {
		tx, err := c.OpenUniStreamSync(ctx)
		if err != nil {
			return
		}
		tx.Write(want)
		tx.Close()
	}()
	rx, err := s.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rx.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := io.ReadAll(rx)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatal("read", len(got), err)
	}
}

// The read that first finds a stream drained tells the owner, which releases
// it and returns the peer's stream credit, even when it read no bytes: an
// empty FIN stream, and a FIN that arrives after the data was read. With one
// incoming stream allowed, the peer's next open succeeds only once the
// previous stream has been released.
func TestZeroByteEOFReleasesStream(t *testing.T) {
	for _, dataFirst := range []bool{false, true} {
		c, s := readPair(t, &Config{MaxIncomingUniStreams: 1})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		tx, err := c.OpenUniStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if dataFirst {
			if _, err := tx.Write([]byte("abc")); err != nil {
				t.Fatal(err)
			}
		} else if err := tx.Close(); err != nil {
			t.Fatal(err)
		}
		rx, err := s.AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if dataFirst {
			got := make([]byte, 3)
			if _, err := io.ReadFull(rx, got); err != nil {
				t.Fatal(err)
			}
			if err := tx.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if n, err := rx.Read(make([]byte, 8)); n != 0 || err != io.EOF {
			t.Fatal("read at the end", n, err)
		}
		open, stop := context.WithTimeout(ctx, 2*time.Second)
		if _, err := c.OpenUniStreamSync(open); err != nil {
			t.Fatal("the drained stream wasn't released", dataFirst, err)
		}
		stop()
		cancel()
	}
}

// A read after CancelRead returns the cancellation, even with data buffered
// that the application could otherwise read.
func TestReadAfterCancelRead(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := c.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte("buffered")); err != nil {
		t.Fatal(err)
	}
	rx, err := s.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Wait until the bytes are there to read, without consuming them.
	if n, err := rx.Peek(make([]byte, len("buffered"))); n != len("buffered") || err != nil {
		t.Fatal(n, err)
	}
	rx.CancelRead(5)
	var reset *StreamError
	if n, err := rx.Read(make([]byte, 16)); n != 0 || !errors.As(err, &reset) || reset.ErrorCode != 5 {
		t.Fatal("read after CancelRead", n, err)
	}
}

// A read made the moment the connection's context closes gets the
// connection's error, never an incomplete stream's buffered bytes: the
// streams end before the context does.
func TestReadAtConnectionCloseGetsTheError(t *testing.T) {
	for round := range 20 {
		c, s := readPair(t, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		tx, err := c.OpenUniStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Write([]byte("incomplete")); err != nil {
			t.Fatal(err)
		}
		rx, err := s.AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := rx.Peek(make([]byte, len("incomplete"))); n != len("incomplete") || err != nil {
			t.Fatal("test needs the bytes buffered", n, err)
		}
		type result struct {
			n   int
			err error
		}
		got := make(chan result, 1)
		go func() {
			<-s.Context().Done()
			n, err := rx.Read(make([]byte, 16))
			got <- result{n, err}
		}()
		if err := c.CloseWithError(7, "gone"); err != nil {
			t.Fatal(err)
		}
		r := <-got
		if r.n != 0 || r.err == nil {
			t.Fatal("round", round, "a read at the connection's close returned", r.n, r.err)
		}
		cancel()
	}
}
