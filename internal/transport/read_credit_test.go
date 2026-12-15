package transport

import (
	"errors"
	"io"
	"math"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/wire"
)

// Readers compare against targets the owner republishes whenever it grants
// credit: after a read that raises the stream's and the connection's limits,
// both targets follow the new limits, and a stream whose final size is known
// has none.
func TestReadTargetsFollowCredit(t *testing.T) {
	p := streamParameters()
	p.InitialMaxData = 1000
	p.InitialMaxStreamDataBidiRemote = 400
	client, server := testPair(t, wire.Version1, p)
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	for remaining := 400; remaining > 0; {
		n, err := client.WriteStream(id, make([]byte, remaining), false)
		if err != nil || n == 0 {
			t.Fatal(n, err)
		}
		remaining -= n
	}
	drivePair(t, client, server, false, false)
	s := server.streams.objects[id]
	if got, want := s.receive.Nudge(), creditNudgeAt(400, 400); got != want {
		t.Fatal("initial stream target", got, want)
	}
	if n, err := server.ReadStreamAt(id, make([]byte, 300), time.Unix(100, 0)); n != 300 || err != nil {
		t.Fatal(n, err)
	}
	if s.receive.Limit() == 400 {
		t.Fatal("test needs the read to raise the stream limit")
	}
	if got, want := s.receive.Nudge(), creditNudgeAt(s.receive.Limit(), s.window); got != want {
		t.Fatal("stream target after credit", got, want)
	}
	flow := server.streams.receive
	if got, want := flow.Nudge(), creditNudgeAt(flow.Limit(), server.streams.window); got != want {
		t.Fatal("connection target after credit", got, want)
	}
	if n, err := client.WriteStream(id, nil, true); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	drivePair(t, client, server, false, false)
	if got := s.receive.Nudge(); got != math.MaxUint64 {
		t.Fatal("a stream with a known final size kept a target", got)
	}
}

// Rejected early data ends the application's reads too, which no longer ask
// the owner: a reader waiting on a rejected stream wakes and gets the
// rejection, as does every read after it.
func TestRejectedEarlyDataEndsReads(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	r := client.StreamReceive(id)
	_, err, wait, _ := r.ReadWait(make([]byte, 8), false)
	if !errors.Is(err, stream.ErrWouldBlock) || wait == nil {
		t.Fatal("test needs a reader waiting", err)
	}
	client.rejectEarlyStreams()
	select {
	case <-wait:
	default:
		t.Fatal("rejection didn't wake the waiting reader")
	}
	if _, err, _, _ := r.ReadWait(make([]byte, 8), false); !errors.Is(err, ErrEarlyDataRejected) {
		t.Fatal("a read after rejection", err)
	}
}

// Connection credit is granted even when the streams whose reads owed it are
// gone by the time the owner accounts for them.
func TestConnectionCreditAfterStreamReleased(t *testing.T) {
	p := streamParameters()
	p.InitialMaxData = 100
	client, server := testPair(t, wire.Version1, p)
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := client.WriteStream(id, make([]byte, 80), true); n != 80 || err != nil {
		t.Fatal(n, err)
	}
	drivePair(t, client, server, false, false)
	r := server.StreamReceive(id)
	if n, err, _, _ := r.ReadWait(make([]byte, 100), false); n != 80 || err != io.EOF {
		t.Fatal(n, err)
	}
	server.NoteRead(id)
	delete(server.streams.objects, id) // released before the owner got to it
	limit := server.streams.receive.Limit()
	server.processReads(time.Unix(100, 0))
	if server.streams.receive.Limit() <= limit {
		t.Fatal("no connection credit for reads of a released stream", server.streams.receive.Limit())
	}
}

// A reset's skipped bytes don't grow the connection's receive window: only
// bytes read do. (The stream's own window stops growing once a reset fixes
// its final size.) 890 skipped bytes within an RTT would double a
// 1,000-byte window if they counted.
func TestResetBytesDontGrowWindows(t *testing.T) {
	p := streamParameters()
	p.InitialMaxStreamDataBidiRemote = 1000
	p.InitialMaxData = 1000
	client, server := testPair(t, wire.Version1, p)
	server.config.MaxStreamReceiveWindow = 1 << 20
	server.config.MaxConnectionReceiveWindow = 1 << 20
	drivePair(t, client, server, false, false)
	server.recovery.RTT.Sampled, server.recovery.RTT.Smoothed = true, 20*time.Millisecond
	id, err := client.OpenStream(false)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := client.WriteStream(id, make([]byte, 10), false); n != 10 || err != nil {
		t.Fatal(n, err)
	}
	drivePair(t, client, server, false, false)
	r := server.StreamReceive(id)
	if n, _, _, _ := r.ReadWait(make([]byte, 10), false); n != 10 {
		t.Fatal(n)
	}
	server.NoteRead(id)
	server.processReads(time.Unix(100, 0))  // starts the sample
	if err := r.Reset(900, 7); err != nil { // 890 bytes skipped, none read
		t.Fatal(err)
	}
	window := server.streams.window
	server.NoteRead(id)
	server.processReads(time.Unix(100, 0).Add(time.Millisecond))
	if server.streams.window != window {
		t.Fatal("reset bytes grew the connection window", window, server.streams.window)
	}
}

// A stream the application read to its end, when the connection then ends
// before the owner accounts for the read, is still released: its release
// callback fires as an owner-side read reaching the end would have fired it.
func TestDrainedStreamReleasedAfterConnectionEnds(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := client.WriteStream(id, []byte("hello"), true); n != 5 || err != nil {
		t.Fatal(n, err)
	}
	drivePair(t, client, server, false, false)
	accepted, err := server.AcceptStream(true)
	if err != nil || accepted != id {
		t.Fatal(accepted, err)
	}
	var released error
	fired := false
	if err := server.AutoReleaseStream(id, func(err error) { fired, released = true, err }); err != nil {
		t.Fatal(err)
	}
	r := server.StreamReceive(id)
	if n, err, _, notify := r.ReadWait(make([]byte, 8), false); n != 5 || err != io.EOF || !notify {
		t.Fatal(n, err, notify)
	}
	server.NoteRead(id)
	server.fail(errors.New("connection lost")) // before the owner got to the read
	server.processReads(time.Unix(100, 0))
	if !fired || released != io.EOF {
		t.Fatal("a drained stream wasn't released after the connection ended", fired, released)
	}
	if server.streams.objects[id] != nil {
		t.Fatal("the released stream stayed")
	}
}

// drainedPeerStream opens a uni stream from client to server carrying data
// and FIN, accepted by the server with a release callback.
func drainedPeerStream(t *testing.T, data string) (client, server *Conn, id uint64, released *error, fired *bool) {
	t.Helper()
	client, server, id, released, fired, _ = countedPeerStream(t, data)
	return client, server, id, released, fired
}

// countedPeerStream is drainedPeerStream that also counts release callbacks.
func countedPeerStream(t *testing.T, data string) (client, server *Conn, id uint64, released *error, fired *bool, calls *int) {
	t.Helper()
	client, server = testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := client.WriteStream(id, []byte(data), true); n != len(data) || err != nil {
		t.Fatal(n, err)
	}
	drivePair(t, client, server, false, false)
	if accepted, err := server.AcceptStream(true); err != nil || accepted != id {
		t.Fatal(accepted, err)
	}
	released, fired, calls = new(error), new(bool), new(int)
	if err := server.AutoReleaseStream(id, func(err error) { *calls++; *fired, *released = true, err }); err != nil {
		t.Fatal(err)
	}
	return client, server, id, released, fired, calls
}

// A stream the application read to its end just before the peer closed, its
// read not yet accounted for, is released as draining begins: teardown then
// clears it, and nothing would release it later.
func TestDrainedStreamReleasedWhenPeerCloses(t *testing.T) {
	_, server, id, released, fired := drainedPeerStream(t, "hello")
	if n, err, _, _ := server.StreamReceive(id).ReadWait(make([]byte, 8), false); n != 5 || err != io.EOF {
		t.Fatal(n, err)
	}
	server.NoteRead(id) // the owner hasn't run it yet
	_ = server.beginDraining(&TransportError{Code: 0}, time.Unix(100, 0))
	if !*fired || *released != io.EOF {
		t.Fatal("a drained stream wasn't released as draining began", *fired, *released)
	}
}

// CancelRead on completed receive storage kept after the connection ended
// discards the unread bytes too, as on a live stream, rather than holding
// them for as long as the application holds the stream.
func TestCancelCompletedReadDiscards(t *testing.T) {
	_, server, id, released, fired := drainedPeerStream(t, "unread bytes")
	r := server.StreamReceive(id)
	_ = server.beginDraining(&TransportError{Code: 0}, time.Unix(100, 0))
	if server.completedReads[id] == nil {
		t.Fatal("test needs the unread stream kept after the connection ended")
	}
	if err := server.CancelRead(id, 5); err != nil {
		t.Fatal(err)
	}
	if !r.Drained() || r.Offset() != uint64(len("unread bytes")) {
		t.Fatal("cancelling completed storage kept its unread bytes", r.Drained(), r.Offset())
	}
	var reset *StreamError
	if _, err, _, _ := r.ReadWait(make([]byte, 4), false); !errors.As(err, &reset) || reset.ErrorCode != 5 {
		t.Fatal("a read after the cancel", err)
	}
	if !*fired {
		t.Fatal("the cancel didn't release the stream", *released)
	}
}

// A local close keeps completed streams for reading, as a peer close does, and
// releases one the application has already read to its end.
func TestLocalCloseKeepsCompletedReads(t *testing.T) {
	_, server, id, released, fired := drainedPeerStream(t, "kept")
	if err := server.CloseWithError(0, "bye", time.Unix(100, 0)); err != nil {
		t.Fatal(err)
	}
	if server.completedReads[id] == nil {
		t.Fatal("a local close dropped a completed stream")
	}
	r := server.StreamReceive(id)
	if r == nil {
		r = server.completedReads[id].receive
	}
	if n, err, _, notify := r.ReadWait(make([]byte, 8), false); n != 4 || err != io.EOF || !notify {
		t.Fatal(n, err, notify)
	}
	if !server.CompleteRead(id) || !*fired || *released != io.EOF {
		t.Fatal("the read-out stream wasn't released", *fired, *released)
	}
}

// Once a connection has closed, read notes are refused, so the reader
// completes the read itself; notes listed before then are completed as it
// closes.
func TestStopReadsHandlesEveryNote(t *testing.T) {
	_, server, id, released, fired, calls := countedPeerStream(t, "last")
	if n, err, _, _ := server.StreamReceive(id).ReadWait(make([]byte, 8), false); n != 4 || err != io.EOF {
		t.Fatal(n, err)
	}
	if !server.NoteRead(id) {
		t.Fatal("a live connection refused a note")
	}
	server.Close() // runs stopReads
	if !*fired || *released != io.EOF {
		t.Fatal("a note listed before the connection closed wasn't completed", *fired, *released)
	}
	if *calls != 1 {
		t.Fatal("the release callback fired", *calls, "times")
	}
	if server.NoteRead(id) {
		t.Fatal("a note was accepted after the connection closed")
	}
}

// Closing discards the buffered data of a stream whose reading was cancelled
// before it completed: no read will take it, and the handle would keep it.
func TestCloseDiscardsCancelledStream(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := client.WriteStream(id, []byte("never read"), false); n != 10 || err != nil {
		t.Fatal(n, err)
	}
	drivePair(t, client, server, false, false)
	if accepted, err := server.AcceptStream(true); err != nil || accepted != id {
		t.Fatal(accepted, err)
	}
	r := server.StreamReceive(id)
	if err := server.CancelRead(id, 3); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if n, err := r.Peek(make([]byte, 1)); n != 0 || err == nil {
		t.Fatal("a cancelled stream kept its buffered data past the close", n, err)
	}
}

// Closing the connection directly (as the endpoint does on removal) keeps a
// complete stream the application hasn't read yet, so it can still read it.
func TestCloseKeepsUnreadCompletedStream(t *testing.T) {
	_, server, id, _, _ := drainedPeerStream(t, "unread")
	r := server.StreamReceive(id)
	server.Close()
	if server.completedReads[id] == nil {
		t.Fatal("closing dropped a complete, unread stream")
	}
	if n, err, _, _ := r.ReadWait(make([]byte, 8), false); n != 6 || err != io.EOF {
		t.Fatal("reading it after the close", n, err)
	}
}

// Closing drops the buffered prefix of a stream that hadn't completed: it can
// no longer be read to its end, reads of it fail with the connection's error
// as before, and the application's handle doesn't keep it.
func TestCloseDiscardsIncompleteStream(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := client.WriteStream(id, []byte("partial"), false); n != 7 || err != nil {
		t.Fatal(n, err)
	}
	drivePair(t, client, server, false, false)
	if accepted, err := server.AcceptStream(true); err != nil || accepted != id {
		t.Fatal(accepted, err)
	}
	r := server.StreamReceive(id)
	server.Close()
	// Its data is gone, and a reader no longer waits: the close ends it.
	if n, err, _, _ := r.ReadWait(make([]byte, 8), false); n != 0 || !errors.Is(err, ErrEndpointClosed) {
		t.Fatal("an incomplete stream kept its buffered data past the close, or still waits", n, err)
	}
}

// Closing after CancelRead keeps the cancellation's error: Stop doesn't
// replace it, as the connection's failure (End) does.
func TestCloseKeepsCancelReadError(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	id, err := client.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.WriteStream(id, []byte("partial"), false); err != nil {
		t.Fatal(err)
	}
	drivePair(t, client, server, false, false)
	if _, err := server.AcceptStream(true); err != nil {
		t.Fatal(err)
	}
	r := server.StreamReceive(id)
	if err := server.CancelRead(id, 5); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if _, err, _, _ := r.ReadWait(make([]byte, 8), false); err == nil || errors.Is(err, ErrEndpointClosed) {
		t.Fatal("the close replaced CancelRead's error", err)
	}
}

// A connection failure ends reading an incomplete stream at once, with the
// connection's error and nothing more of its buffered prefix, as reads
// through the owner did, even before teardown; a complete stream stays
// readable to its end.
func TestFailureEndsIncompleteReads(t *testing.T) {
	client, server := testPair(t, wire.Version1, streamParameters())
	drivePair(t, client, server, false, false)
	partial, err := client.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	complete, err := client.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := client.WriteStream(partial, []byte("partial"), false); n != 7 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := client.WriteStream(complete, []byte("whole"), true); n != 5 || err != nil {
		t.Fatal(n, err)
	}
	drivePair(t, client, server, false, false)
	for range 2 {
		if _, err := server.AcceptStream(true); err != nil {
			t.Fatal(err)
		}
	}
	p, w := server.StreamReceive(partial), server.StreamReceive(complete)
	cause := server.fail(errors.New("connection lost"))
	if n, err, _, _ := p.ReadWait(make([]byte, 8), false); n != 0 || err != cause {
		t.Fatal("an incomplete stream after the failure", n, err)
	}
	if n, err, _, _ := w.ReadWait(make([]byte, 8), false); n != 5 || err != io.EOF {
		t.Fatal("a complete stream after the failure", n, err)
	}
}
