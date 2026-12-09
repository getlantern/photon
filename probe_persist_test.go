package quic

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// downConn drops every datagram it receives while down is set, as a network
// that has gone away does.
type downConn struct {
	net.PacketConn
	down atomic.Bool
	// dcids collects the first four bytes of each short-header packet's
	// destination CID written while watch is set.
	watch atomic.Bool
	mu    sync.Mutex
	dcids map[string]bool
}

func (c *downConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if c.watch.Load() && len(b) > 5 && b[0]&0x80 == 0 {
		c.mu.Lock()
		if c.dcids == nil {
			c.dcids = map[string]bool{}
		}
		c.dcids[string(b[1:5])] = true
		c.mu.Unlock()
	}
	return c.PacketConn.WriteTo(b, addr)
}

func (c *downConn) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		n, addr, err := c.PacketConn.ReadFrom(b)
		if err != nil || !c.down.Load() {
			return n, addr, err
		}
	}
}

// Probe keeps probing, backing off, until its context ends, as quic-go's
// does: it doesn't give up after one round of validation. On a network that
// stays down it returns the context's error; on one that comes back after
// the first round would have expired, it succeeds.
func TestPublicProbeRetriesUntilContext(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out a validation round")
	}
	ct, st := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", st, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	primary := migrationTransport(t)
	client, err := primary.Dial(ctx, listener.Addr(), ct, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	if _, err := listener.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	conn := &downConn{PacketConn: socket}
	conn.down.Store(true)
	alternative := &Transport{Conn: conn}
	defer func() { alternative.Close(); socket.Close() }()
	path, err := client.AddPath(alternative)
	if err != nil {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, 1500*time.Millisecond)
	err = path.Probe(short)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("probe of a dead network", err)
	}
	// Down past the first round's three PTOs, then back.
	go func() {
		time.Sleep(4 * time.Second)
		conn.down.Store(false)
	}()
	start := time.Now()
	conn.watch.Store(true)
	if err := path.Probe(ctx); err != nil {
		t.Fatal("probe of a network that came back", err)
	}
	conn.watch.Store(false)
	// One candidate kept probing, on one peer CID: rounds back off rather
	// than give up and spend a CID each.
	conn.mu.Lock()
	cids := len(conn.dcids)
	conn.mu.Unlock()
	if cids != 1 {
		t.Fatal("probe rounds used peer CIDs:", cids)
	}
	if elapsed := time.Since(start); elapsed < 4*time.Second {
		t.Fatal("validated while the network was down", elapsed)
	}
	if err := path.Switch(); err != nil {
		t.Fatal("switch", err)
	}
}

// A candidate lost while Probe waits, as one whose peer CID is revoked is,
// is replaced, on a fresh CID, and probing goes on until validation.
func TestPublicProbeReplacesLostCandidate(t *testing.T) {
	ct, st := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", st, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := migrationTransport(t).Dial(ctx, listener.Addr(), ct, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	if _, err := listener.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	conn := &downConn{PacketConn: socket}
	conn.down.Store(true)
	conn.watch.Store(true)
	alternative := &Transport{Conn: conn}
	defer func() { alternative.Close(); socket.Close() }()
	path, err := client.AddPath(alternative)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- path.Probe(ctx) }()
	lost := 0
	for lost < 3 && ctx.Err() == nil {
		time.Sleep(100 * time.Millisecond)
		if path.migration.LoseCandidate(ctx) == nil {
			lost++
		}
	}
	conn.down.Store(false)
	if err := <-done; err != nil || lost != 3 {
		t.Fatal("probe after lost candidates", lost, err)
	}
	conn.mu.Lock()
	cids := len(conn.dcids)
	conn.mu.Unlock()
	if cids < 2 {
		t.Fatal("replacement candidates reused the lost one's CID", cids)
	}
	if err := path.Switch(); err != nil {
		t.Fatal("switch", err)
	}
}

// Once the connection closes, Probe returns its error: the peer's close,
// here, as an ApplicationError.
func TestPublicProbeReturnsConnectionError(t *testing.T) {
	ct, st := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", st, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := migrationTransport(t).Dial(ctx, listener.Addr(), ct, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	conn := &downConn{PacketConn: socket}
	conn.down.Store(true)
	alternative := &Transport{Conn: conn}
	defer func() { alternative.Close(); socket.Close() }()
	path, err := client.AddPath(alternative)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		server.CloseWithError(7, "bye")
	}()
	var appErr *ApplicationError
	if err := path.Probe(ctx); !errors.As(err, &appErr) || appErr.ErrorCode != 7 {
		t.Fatal("probe after the peer closed", err)
	}
}

// Probe returns context.Cause(ctx), including for a context canceled
// before it starts and while another Probe holds the handle.
func TestPublicProbeReturnsContextCause(t *testing.T) {
	ct, st := dialTLS(t)
	listener, err := ListenAddr("127.0.0.1:0", st, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := migrationTransport(t).Dial(ctx, listener.Addr(), ct, &Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "")
	if _, err := listener.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	conn := &downConn{PacketConn: socket}
	conn.down.Store(true)
	alternative := &Transport{Conn: conn}
	defer func() { alternative.Close(); socket.Close() }()
	path, err := client.AddPath(alternative)
	if err != nil {
		t.Fatal(err)
	}
	cause := errors.New("network changed again")
	canceled, stop := context.WithCancelCause(ctx)
	stop(cause)
	if err := path.Probe(canceled); !errors.Is(err, cause) {
		t.Fatal("already canceled", err)
	}
	// One Probe holds the handle; another waits for it and is canceled.
	holding, release := context.WithCancel(ctx)
	defer release()
	go path.Probe(holding)
	time.Sleep(100 * time.Millisecond)
	waiting, stopWaiting := context.WithCancelCause(ctx)
	go func() {
		time.Sleep(100 * time.Millisecond)
		stopWaiting(cause)
	}()
	if err := path.Probe(waiting); !errors.Is(err, cause) {
		t.Fatal("canceled while waiting for the handle", err)
	}
}
