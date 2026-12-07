package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/getlantern/photon/internal/stream"
	"github.com/getlantern/photon/internal/token"
	"github.com/getlantern/photon/internal/wire"
	"golang.org/x/sys/unix"
)

// netnsRouted builds two network namespaces joined through a third that
// routes between them, its link toward the server at mtu bytes, and returns
// a function that runs ip commands in the router. It needs root.
func netnsRouted(t *testing.T, v6 bool, mtu int) (client, server string, router func(...string)) {
	t.Helper()
	prefix := fmt.Sprintf("pt%d", os.Getpid()%100000)
	if v6 {
		prefix += "s"
	}
	run := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("ip", args...).CombinedOutput(); err != nil {
			t.Fatalf("ip %s: %v: %s", strings.Join(args, " "), err, out)
		}
	}
	a, r, b := prefix+"a", prefix+"r", prefix+"b"
	for _, ns := range []string{a, r, b} {
		run("netns", "add", ns)
		t.Cleanup(func() { exec.Command("ip", "netns", "del", ns).Run() })
		run("-n", ns, "link", "set", "lo", "up")
	}
	run("link", "add", prefix+"va", "type", "veth", "peer", "name", prefix+"ra")
	run("link", "set", prefix+"va", "netns", a)
	run("link", "set", prefix+"ra", "netns", r)
	run("link", "add", prefix+"vb", "type", "veth", "peer", "name", prefix+"rb")
	run("link", "set", prefix+"vb", "netns", b)
	run("link", "set", prefix+"rb", "netns", r)
	family, aAddr, r1, r2, bAddr, bits := "-4", "10.77.1.2", "10.77.1.1", "10.77.2.1", "10.77.2.2", "24"
	if v6 {
		family, aAddr, r1, r2, bAddr, bits = "-6", "fd77:1::2", "fd77:1::1", "fd77:2::1", "fd77:2::2", "64"
		for _, ns := range []string{a, r, b} {
			exec.Command("ip", "netns", "exec", ns, "sysctl", "-qw", "net.ipv6.conf.all.accept_dad=0").Run()
			exec.Command("ip", "netns", "exec", ns, "sysctl", "-qw", "net.ipv6.conf.default.accept_dad=0").Run()
		}
	}
	run("-n", a, family, "addr", "add", aAddr+"/"+bits, "dev", prefix+"va", "nodad")
	run("-n", r, family, "addr", "add", r1+"/"+bits, "dev", prefix+"ra", "nodad")
	run("-n", r, family, "addr", "add", r2+"/"+bits, "dev", prefix+"rb", "nodad")
	run("-n", b, family, "addr", "add", bAddr+"/"+bits, "dev", prefix+"vb", "nodad")
	run("-n", a, "link", "set", prefix+"va", "up")
	run("-n", r, "link", "set", prefix+"ra", "up")
	run("-n", r, "link", "set", prefix+"rb", "up", "mtu", fmt.Sprint(mtu))
	run("-n", b, "link", "set", prefix+"vb", "up")
	run("-n", a, family, "route", "add", "default", "via", r1)
	run("-n", b, family, "route", "add", "default", "via", r2)
	forward := "net.ipv4.ip_forward=1"
	if v6 {
		forward = "net.ipv6.conf.all.forwarding=1"
	}
	if out, err := exec.Command("ip", "netns", "exec", r, "sysctl", "-qw", forward).CombinedOutput(); err != nil {
		t.Fatalf("forwarding: %v %s", err, out)
	}
	router = func(args ...string) { run(append([]string{"-n", r}, args...)...) }
	return a, b, router
}

// listenIn opens a UDP socket in network namespace ns. A socket keeps the
// namespace it was made in, so only the thread that makes it moves, and that
// thread is left locked to end with its goroutine.
func listenIn(t *testing.T, ns, network, address string) *net.UDPConn {
	t.Helper()
	type result struct {
		socket *net.UDPConn
		err    error
	}
	done := make(chan result)
	go func() {
		runtime.LockOSThread()
		fd, err := unix.Open("/run/netns/"+ns, unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			done <- result{err: err}
			return
		}
		defer unix.Close(fd)
		if err := unix.Setns(fd, unix.CLONE_NEWNET); err != nil {
			done <- result{err: err}
			return
		}
		addr, err := net.ResolveUDPAddr(network, address)
		if err != nil {
			done <- result{err: err}
			return
		}
		socket, err := net.ListenUDP(network, addr)
		done <- result{socket, err}
	}()
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	t.Cleanup(func() { r.socket.Close() })
	return r.socket
}

// Through a router whose next link is smaller, the router's ICMP Packet Too
// Big is what sets the size. A path that starts behind it settles on the
// router's limit without losing probes there three times; one whose link
// shrinks under a transfer drops to that limit, not the 1200-byte fallback a
// black hole leaves for ten minutes (TestMTUConstrainedRelay).
func TestPacketTooBigFromRouter(t *testing.T) {
	if os.Getenv("PHOTON_NETNS_TESTS") != "1" || os.Geteuid() != 0 {
		t.Skip("needs root and PHOTON_NETNS_TESTS=1: builds network namespaces")
	}
	if _, err := exec.LookPath("ip"); err != nil {
		t.Skip("needs iproute2")
	}
	for _, v6 := range []bool{false, true} {
		for _, shrink := range []bool{false, true} {
			t.Run(fmt.Sprintf("v6=%t/shrink=%t", v6, shrink), func(t *testing.T) {
				start := 1280
				if shrink {
					start = 1500
				}
				clientNS, serverNS, router := netnsRouted(t, v6, start)
				network, clientAddr, serverAddr, limit := "udp4", "10.77.1.2:0", "10.77.2.2:4433", 1280-28
				if v6 {
					network, clientAddr, serverAddr, limit = "udp6", "[fd77:1::2]:0", "[fd77:2::2]:4433", 1280-48
				}
				ss, cs := listenIn(t, serverNS, network, serverAddr), listenIn(t, clientNS, network, clientAddr)
				client, template := testPair(t, wire.Version1, streamParameters())
				client.config.EnableMigration = true
				template.config.EnableMigration = true
				codec, _ := token.NewRetryTokens([32]byte{17}, nil, time.Minute)
				endpoint, err := NewServerEndpoint(template.config, codec, 4)
				if err != nil {
					t.Fatal(err)
				}
				sr, err := NewUDPServer(ss, endpoint)
				if err != nil {
					t.Fatal(err)
				}
				defer sr.Close()
				ce, err := NewClientEndpoint(client, ss.LocalAddr().(*net.UDPAddr).AddrPort())
				if err != nil {
					t.Fatal(err)
				}
				cr, err := NewUDPServer(cs, ce)
				if err != nil {
					t.Fatal(err)
				}
				defer cr.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				server, _, err := sr.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				settled := func(size int) error {
					return cr.Wait(ctx, func(*ServerEndpoint) (bool, error) {
						if !client.confirmed || client.multipath == nil {
							return false, nil
						}
						a := client.multipath.paths[0].application
						return a.mtu != nil && a.mtu.confirmed == size && a.mtu.upper == size, nil
					})
				}
				if shrink {
					full := 1452
					if err := settled(full); err != nil {
						t.Fatal("never reached the full size:", err)
					}
					router("link", "set", strings.TrimSuffix(clientNS, "a")+"rb", "mtu", "1280")
				}
				began := time.Now()
				payload := bytes.Repeat([]byte("photon"), 50000)
				var id uint64
				if err := cr.Do(ctx, func(*ServerEndpoint) error {
					var err error
					id, err = client.OpenStream(false)
					return err
				}); err != nil {
					t.Fatal(err)
				}
				// The writer fills the send buffer, then waits for room while
				// the server reads below.
				written := make(chan error, 1)
				go func() {
					offset := 0
					written <- cr.Wait(ctx, func(*ServerEndpoint) (bool, error) {
						for offset < len(payload) {
							n, err := client.WriteStream(id, payload[offset:], true)
							offset += n
							if errors.Is(err, stream.ErrWouldBlock) || err == nil && n == 0 {
								return false, nil
							}
							if err != nil {
								return false, err
							}
						}
						return true, nil
					})
				}()
				var received []byte
				haveStream := false
				if err := sr.Wait(ctx, func(*ServerEndpoint) (bool, error) {
					if !haveStream {
						accepted, err := server.AcceptStream(false)
						if errors.Is(err, stream.ErrWouldBlock) {
							return false, nil
						}
						if err != nil {
							return false, err
						}
						haveStream = accepted == id
					}
					for {
						var buf [8192]byte
						n, err := server.ReadStream(id, buf[:])
						received = append(received, buf[:n]...)
						if errors.Is(err, stream.ErrWouldBlock) {
							return false, nil
						}
						if errors.Is(err, io.EOF) {
							return true, nil
						}
						if err != nil {
							return false, err
						}
					}
				}); err != nil {
					var clientErr, serverErr error
					cr.Do(context.Background(), func(*ServerEndpoint) error { clientErr = client.err; return nil })
					sr.Do(context.Background(), func(*ServerEndpoint) error { serverErr = server.err; return nil })
					t.Fatalf("%v (client: %v, server: %v)", err, clientErr, serverErr)
				}
				if err := <-written; err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(received, payload) {
					t.Fatal("payload mismatch", len(received))
				}
				if err := settled(limit); err != nil {
					t.Fatal("never settled on the router's limit:", err)
				}
				if err := cr.Do(ctx, func(*ServerEndpoint) error {
					a := client.multipath.paths[0].application
					if a.mtuTooBig == 0 {
						return fmt.Errorf("no Packet Too Big was applied")
					}
					t.Logf("settled at %d after %d Packet Too Big, %v after the transfer began", a.mtu.confirmed, a.mtuTooBig, time.Since(began).Round(time.Millisecond))
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
