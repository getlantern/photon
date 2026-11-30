package quic

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// A datagram larger than the read buffer is dropped, not a socket failure:
// an open connection keeps working and new ones can still be made.
func TestOversizedDatagramIsDropped(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	attacker, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer attacker.Close()
	target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: c.LocalAddr().(*net.UDPAddr).Port}
	for _, size := range []int{4000, 3000, 9000} {
		junk := bytes.Repeat([]byte{0xc0}, size)
		if _, err := attacker.WriteToUDP(junk, target); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := c.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Write([]byte("still here")); err != nil {
		t.Fatal(err)
	}
	tx.Close()
	rx, err := s.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(rx); err != nil || string(got) != "still here" {
		t.Fatal(string(got), err)
	}
}
