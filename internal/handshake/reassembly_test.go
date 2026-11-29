package handshake

import (
	"bytes"
	"errors"
	"testing"

	"github.com/getlantern/photon/internal/wire"
)

func TestReassembly(t *testing.T) {
	r := newReassembler(16)
	if err := r.push(5, []byte("world")); err != nil {
		t.Fatal(err)
	}
	if b := r.pop(); len(b) != 0 {
		t.Fatal("released data past gap")
	}
	if err := r.push(7, []byte("rld")); err != nil {
		t.Fatal("duplicate", err)
	}
	if err := r.push(4, []byte("!BAD")); !errors.Is(err, ErrCryptoConflict) {
		t.Fatal(err)
	}
	if r.present[4] {
		t.Fatal("failed insertion changed state")
	}
	if err := r.push(0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if b := r.pop(); string(b) != "helloworld" {
		t.Fatalf("%q", b)
	}
	if err := r.push(0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if len(r.pop()) != 0 {
		t.Fatal("duplicate delivered twice")
	}
	if err := r.push(8, []byte("ld0123456789abcdef")); err != nil {
		t.Fatal(err)
	}
	if b := r.pop(); string(b) != "0123456789abcdef" {
		t.Fatalf("wrap: %q", b)
	}
	if err := r.push(1000000000000, []byte{1}); !errors.Is(err, ErrCryptoBuffer) {
		t.Fatal(err)
	}
	if err := r.push(wire.MaxVarint, []byte{1}); !errors.Is(err, wire.ErrVarintRange) {
		t.Fatal(err)
	}
	if err := r.push(wire.MaxVarint, nil); err != nil {
		t.Fatal("empty data", err)
	}
}

func FuzzReassembly(f *testing.F) {
	f.Add([]byte("hello world"), uint8(3))
	f.Fuzz(func(t *testing.T, data []byte, chunk uint8) {
		if len(data) > 4096 {
			return
		}
		r := newReassembler(4096)
		size := int(chunk) + 1
		for end := len(data); end > 0; {
			start := max(0, end-size)
			if err := r.push(uint64(start), data[start:end]); err != nil {
				t.Fatal(err)
			}
			end = start
		}
		if out := r.pop(); !bytes.Equal(out, data) {
			t.Fatal("out-of-order reassembly")
		}
		if out := r.pop(); len(out) != 0 {
			t.Fatal("delivered twice")
		}
	})
}

// A handshake-sized CRYPTO stream allocates a ring sized to it, not the
// whole 64 KiB window.
func TestReassemblerSizesRingToData(t *testing.T) {
	r := newReassembler(CryptoWindow)
	hello := make([]byte, 1800)
	for i := range hello {
		hello[i] = byte(i)
	}
	if err := r.push(0, hello); err != nil {
		t.Fatal(err)
	}
	if len(r.data) != 2048 || len(r.present) != 2048 {
		t.Fatalf("1800 bytes allocated a %d-byte ring, want 2048", len(r.data))
	}
	if got := r.pop(); !bytes.Equal(got, hello) {
		t.Fatal("bytes changed")
	}
	if fresh := newReassembler(CryptoWindow); fresh.data != nil {
		t.Fatal("a new reassembler allocated before receiving anything")
	}
}

// Growing the ring keeps every buffered byte at its offset: out-of-order
// pieces received before growth still assemble, and a conflicting
// retransmission of a buffered byte is still caught after it.
func TestReassemblerGrowthKeepsBufferedBytes(t *testing.T) {
	r := newReassembler(CryptoWindow)
	want := make([]byte, 10000)
	for i := range want {
		want[i] = byte(i*31 + 7)
	}
	if err := r.push(500, want[500:900]); err != nil { // ring of 1024
		t.Fatal(err)
	}
	if err := r.push(9000, want[9000:]); err != nil { // grows to 16384
		t.Fatal(err)
	}
	if len(r.data) != 16384 {
		t.Fatalf("ring %d, want 16384", len(r.data))
	}
	bad := append([]byte(nil), want[600:601]...)
	bad[0] ^= 0xff
	if err := r.push(600, bad); err != ErrCryptoConflict {
		t.Fatal("conflict with a byte buffered before growth went unseen", err)
	}
	if err := r.push(0, want[:500]); err != nil {
		t.Fatal(err)
	}
	if err := r.push(900, want[900:9000]); err != nil {
		t.Fatal(err)
	}
	if got := r.pop(); !bytes.Equal(got, want) {
		t.Fatalf("reassembled %d bytes, want %d intact", len(got), len(want))
	}
}

// Growth after delivery remaps buffered bytes by their stream offset, not by
// their position past the delivered prefix.
func TestReassemblerGrowthAfterDelivery(t *testing.T) {
	r := newReassembler(CryptoWindow)
	want := make([]byte, 6000)
	for i := range want {
		want[i] = byte(i*13 + 1)
	}
	if err := r.push(0, want[:700]); err != nil {
		t.Fatal(err)
	}
	if got := r.pop(); !bytes.Equal(got, want[:700]) {
		t.Fatal("prefix")
	}
	if err := r.push(1000, want[1000:1500]); err != nil { // buffered past a gap
		t.Fatal(err)
	}
	if err := r.push(5000, want[5000:]); err != nil { // grows the ring
		t.Fatal(err)
	}
	if err := r.push(700, want[700:1000]); err != nil {
		t.Fatal(err)
	}
	if err := r.push(1500, want[1500:5000]); err != nil {
		t.Fatal(err)
	}
	if got := r.pop(); !bytes.Equal(got, want[700:]) {
		t.Fatal("bytes buffered before growth moved")
	}
}
