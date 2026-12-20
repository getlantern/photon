package transport

import (
	"sync"
	"testing"
)

// Statistics never mixes two publications: while the owner alternates full
// publishes and received-counters-only ones, every snapshot a reader takes
// has its received pair from one publication (bytes == packets here) and no
// sent counter newer than it (each full publish sets them equal to it).
func TestStatisticsSnapshotIsOnePublication(t *testing.T) {
	c := &Conn{}
	stop := make(chan struct{})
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
		}
	}()
	for range 200000 {
		s := c.Statistics()
		if s.BytesReceived != s.PacketsReceived || s.BytesSent > s.BytesReceived || s.BytesSent != s.PacketsSent {
			close(stop)
			wg.Wait()
			t.Fatalf("snapshot mixes publications: %+v", s)
		}
	}
	close(stop)
	wg.Wait()
}
