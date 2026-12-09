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
