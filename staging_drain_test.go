package quic

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"
	"time"
)

// Streams written concurrently in sizes that make their staging buffers grow
// while the owner drains them each deliver exactly their own bytes.
func TestConcurrentStagingGrowthDeliversIntact(t *testing.T) {
	c, s := readPair(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	const streams = 8
	sizes := []int{100, 3000, 5000, 9000, 17000, 700, 31000}
	payload := func(i int) []byte {
		var b bytes.Buffer
		for round := range 20 {
			for _, n := range sizes {
				b.Write(bytes.Repeat([]byte{byte('A' + i), byte(round)}, n/2))
			}
		}
		return b.Bytes()
	}
	var wg sync.WaitGroup
	for i := range streams {
		wg.Go(func() {
			tx, err := c.OpenStreamSync(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			want := payload(i)
			for off := 0; off < len(want); {
				n := sizes[off%len(sizes)]
				end := min(off+n, len(want))
				if _, err := tx.Write(want[off:end]); err != nil {
					t.Error(err)
					return
				}
				off = end
			}
			tx.Close()
		})
	}
	// Read every stream at once: they share the connection's credit.
	var readers sync.WaitGroup
	for range streams {
		rx, err := s.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		readers.Go(func() {
			got, err := io.ReadAll(rx)
			if err != nil {
				t.Error(err)
				return
			}
			i := int(got[0] - 'A')
			if i < 0 || i >= streams || !bytes.Equal(got, payload(i)) {
				t.Error("stream", rx.StreamID(), "delivered bytes not its own", len(got))
			}
		})
	}
	readers.Wait()
	wg.Wait()
}
