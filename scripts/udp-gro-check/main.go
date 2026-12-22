//go:build linux

// Command udp-gro-check tests whether this kernel's UDP_GRO keeps datagrams
// with different ECN marks apart, which photon needs before PHOTON_GRO=1 is
// safe (docs/UDP_GRO.md). Upstream kernels before 6.9 may not; many
// distributions carry the fix.
//
// It needs root, ip and ethtool. It creates two network namespaces joined by
// a veth pair, sends datagrams that each carry their own mark in the first
// byte, and compares that with the mark each read reports. Marks that all
// match come first: unless those merge, the mixed result means nothing.
//
//	go build -o /tmp/udp-gro-check ./scripts/udp-gro-check && sudo /tmp/udp-gro-check
//
// It exits 0 if the kernel is safe, 1 if it isn't, and 2 if it can't tell.
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	datagramSize = 1200
	datagrams    = 20000
	ect0, ce     = 2, 3
)

func main() {
	role, addr, mixed := flag.String("role", "", "internal"), flag.String("addr", "", "internal"), flag.Bool("mixed", false, "internal")
	flag.Parse()
	switch *role {
	case "send":
		send(netip.MustParseAddrPort(*addr), *mixed)
	case "receive":
		receive(netip.MustParseAddrPort(*addr))
	default:
		os.Exit(check())
	}
}

func check() int {
	a, b := fmt.Sprintf("grocheck-a-%d", os.Getpid()), fmt.Sprintf("grocheck-b-%d", os.Getpid())
	defer func() {
		for _, ns := range []string{a, b} {
			_ = exec.Command("ip", "netns", "del", ns).Run()
		}
	}()
	in := func(ns string, args ...string) []string { return append([]string{"ip", "netns", "exec", ns}, args...) }
	for _, args := range [][]string{
		{"ip", "netns", "add", a},
		{"ip", "netns", "add", b},
		{"ip", "link", "add", "va", "netns", a, "type", "veth", "peer", "name", "vb", "netns", b},
		{"ip", "-n", a, "addr", "add", "10.77.0.1/24", "dev", "va"},
		{"ip", "-n", b, "addr", "add", "10.77.0.2/24", "dev", "vb"},
		{"ip", "-n", a, "addr", "add", "fd77::1/64", "dev", "va", "nodad"},
		{"ip", "-n", b, "addr", "add", "fd77::2/64", "dev", "vb", "nodad"},
		// veth passes packets to the receiver's GRO only if the sender doesn't
		// offload segmentation.
		in(a, "ethtool", "-K", "va", "tso", "off", "tx-udp-segmentation", "off"),
		in(b, "ethtool", "-K", "vb", "gro", "on"),
		// Hold packets briefly, or each send is delivered before the next.
		in(b, "sh", "-c", "echo 100000 > /sys/class/net/vb/gro_flush_timeout && echo 10 > /sys/class/net/vb/napi_defer_hard_irqs"),
		{"ip", "-n", a, "link", "set", "va", "up"},
		{"ip", "-n", b, "link", "set", "vb", "up"},
	} {
		if out, err := exec.Command(args[0], args[1:]...).CombinedOutput(); err != nil {
			fmt.Printf("can't tell: %s: %v: %s\n", strings.Join(args, " "), err, out)
			return 2
		}
	}
	self, err := os.Executable()
	if err != nil {
		fmt.Println("can't tell:", err)
		return 2
	}
	result := 0
	for _, family := range []struct{ name, addr string }{{"IPv4", "10.77.0.2:9000"}, {"IPv6", "[fd77::2]:9000"}} {
		var got [2]outcome
		for i, mixed := range []bool{false, true} {
			args := in(b, self, "-role", "receive", "-addr", family.addr)
			receiver := exec.Command(args[0], args[1:]...)
			var out strings.Builder
			receiver.Stdout, receiver.Stderr = &out, &out
			if err := receiver.Start(); err != nil {
				fmt.Println("can't tell:", err)
				return 2
			}
			time.Sleep(300 * time.Millisecond)
			args = in(a, self, "-role", "send", "-addr", family.addr, fmt.Sprintf("-mixed=%t", mixed))
			sent, sendErr := exec.Command(args[0], args[1:]...).CombinedOutput()
			waitErr := receiver.Wait()
			if _, err := fmt.Sscan(out.String(), &got[i].datagrams, &got[i].reads, &got[i].wrong); err != nil || sendErr != nil || waitErr != nil {
				fmt.Printf("can't tell: %s: send %v %s, receive %v %s\n", family.name, sendErr, sent, waitErr, out.String())
				return 2
			}
		}
		same, mix := got[0], got[1]
		fmt.Printf("%s: one mark: %d datagrams in %d reads, %d wrong; two marks: %d in %d, %d wrong: ", family.name, same.datagrams, same.reads, same.wrong, mix.datagrams, mix.reads, mix.wrong)
		switch {
		case mix.wrong > 0 || same.wrong > 0:
			fmt.Println("UNSAFE, marks were merged")
			result = 1
		case same.datagrams < 2*same.reads || mix.datagrams < datagrams/2:
			fmt.Println("CAN'T TELL, nothing merged or too much was lost")
			if result == 0 {
				result = 2
			}
		default:
			fmt.Println("safe")
		}
	}
	return result
}

type outcome struct{ datagrams, reads, wrong int }

func fatal(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(3)
	}
}

func send(to netip.AddrPort, mixed bool) {
	c, err := net.DialUDP("udp", nil, net.UDPAddrFromAddrPort(to))
	fatal(err)
	payload, oob := make([]byte, datagramSize), make([]byte, unix.CmsgSpace(4))
	h := (*unix.Cmsghdr)(unsafe.Pointer(&oob[0]))
	h.Level, h.Type = unix.IPPROTO_IP, unix.IP_TOS
	if to.Addr().Is6() {
		h.Level, h.Type = unix.IPPROTO_IPV6, unix.IPV6_TCLASS
	}
	h.SetLen(unix.CmsgLen(4))
	for i := range datagrams {
		payload[0] = ect0
		if mixed && i%2 == 1 {
			payload[0] = ce
		}
		binary.NativeEndian.PutUint32(oob[unix.CmsgLen(0):], uint32(payload[0]))
		_, _, err := c.WriteMsgUDP(payload, oob, nil)
		fatal(err)
		if i%64 == 63 {
			time.Sleep(200 * time.Microsecond)
		}
	}
}

// receive prints the datagrams and reads it got, and how many datagrams were
// reported with a mark they weren't sent with.
func receive(at netip.AddrPort) {
	c, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(at))
	fatal(err)
	fatal(c.SetReadBuffer(4 << 20))
	raw, err := c.SyscallConn()
	fatal(err)
	level, option, kind := unix.IPPROTO_IP, unix.IP_RECVTOS, int32(unix.IP_TOS)
	if at.Addr().Is6() {
		level, option, kind = unix.IPPROTO_IPV6, unix.IPV6_RECVTCLASS, unix.IPV6_TCLASS
	}
	var optErr error
	fatal(raw.Control(func(fd uintptr) {
		if optErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_UDP, unix.UDP_GRO, 1); optErr == nil {
			optErr = unix.SetsockoptInt(int(fd), level, option, 1)
		}
	}))
	fatal(optErr)
	b, oob := make([]byte, 65535), make([]byte, 128)
	var got outcome
	fatal(c.SetReadDeadline(time.Now().Add(2 * time.Second)))
	for {
		n, oobn, _, _, err := c.ReadMsgUDPAddrPort(b, oob)
		if err != nil {
			break
		}
		mark := byte(0xff)
		messages, err := unix.ParseSocketControlMessage(oob[:oobn])
		fatal(err)
		for _, m := range messages {
			if m.Header.Level == int32(level) && m.Header.Type == kind && len(m.Data) > 0 {
				mark = m.Data[0] & 3
			}
		}
		got.reads++
		for at := 0; at < n; at += datagramSize {
			got.datagrams++
			if b[at] != mark {
				got.wrong++
			}
		}
	}
	fmt.Println(got.datagrams, got.reads, got.wrong)
}
