package transport

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// A call waiting for a write on another owner's socket, as Path.Switch does,
// returns once the write is done, even when the connection then has nothing to
// send: on a dead network nothing else would wake it before the idle timeout.
// What the call then leaves to send goes out at once, too.
func TestForeignWriteCompletionWakesWaiter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	listen := func() *net.UDPConn {
		socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { socket.Close() })
		return socket
	}
	ss := listen()
	client, server, owner, peer := wildcardRuntimes(t, ctx, wire.Version1, []*net.UDPConn{ss}, listen(), ss.LocalAddr().(*net.UDPAddr).AddrPort())
	h, err := owner.handoffTarget(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Commands here aren't activity, which would run the waiter by itself.
	quietly := func(run func()) {
		t.Helper()
		if _, err := owner.invoke(ctx, func(*ServerEndpoint) error { run(); return nil }, false); err != nil {
			t.Fatal(err)
		}
	}
	// Let the handshake's exchanges and timers run out.
	for quiet := false; !quiet; time.Sleep(20 * time.Millisecond) {
		quietly(func() {
			at := client.RecoveryDeadline()
			quiet = client.confirmed && (at.IsZero() || time.Until(at) > 5*time.Second)
		})
		if ctx.Err() != nil {
			t.Fatal("the connection never went quiet")
		}
	}
	result := make(chan foreignWriteResult, 1)
	quietly(func() {
		client.pendingWrite = &pendingForeignWrite{out: &Outbound{Conn: client}, result: result, notify: h.changed}
	})
	done := make(chan error, 1)
	go func() {
		done <- owner.Wait(ctx, func(*ServerEndpoint) (bool, error) {
			if client.pendingWrite != nil {
				return false, nil
			}
			id, err := client.OpenStream(false)
			if err == nil {
				_, err = client.WriteStream(id, []byte("sent"), true)
			}
			return true, err
		})
	}()
	parkedCount(t, owner, 1)
	// On the owner's turn, so that turn's send pass settles the write. The
	// writer's notice, left out, could come a turn later and hide a stall.
	quietly(func() { result <- foreignWriteResult{} })
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the write's end didn't wake its waiter")
	}
	arrival, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if err := peer.Wait(arrival, func(*ServerEndpoint) (bool, error) {
		_, err := server.AcceptStream(false)
		return err == nil, nil
	}); err != nil {
		t.Fatal("what the waiter queued wasn't sent: ", err)
	}
}
