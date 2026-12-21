package transport

import (
	"sync"
	"testing"
)

// Statistics never mixes two publications: while the owner alternates full
// publishes (n even: every counter n) and received-counters-only ones (n odd:
// received n), every snapshot a reader takes is exactly one publication's:
// its received pair is one n, and its sent pair the last even one, n &^ 1.
func TestStatisticsSnapshotIsOnePublication(t *testing.T) {
	c := &Conn{}
	stop := make(chan struct{})
	started := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for n := uint64(1); ; n++ {
			select {
			case <-stop:
				return
			default:
			}
			c.receivedTotals = receiveAccounting{bytes: n, packets: n}
			if n%2 == 0 {
				c.sentTotals.bytes, c.sentTotals.packets = n, n
				c.publishStatistics()
			} else {
				c.publishReceivedStatistics()
			}
			if n == 3 {
				close(started)
			}
		}
	}()
	<-started
	first := c.Statistics().BytesReceived
	var last uint64
	for range 200000 {
		s := c.Statistics()
		last = s.BytesReceived
		if s.BytesReceived != s.PacketsReceived || s.BytesSent != s.BytesReceived&^1 || s.BytesSent != s.PacketsSent {
			close(stop)
			wg.Wait()
			t.Fatalf("snapshot mixes publications: %+v", s)
		}
	}
	close(stop)
	wg.Wait()
	if last <= first {
		t.Fatal("the reader saw no publication after", first)
	}
}
