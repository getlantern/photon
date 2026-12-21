package transport

import (
	"sync"
	"testing"
	"time"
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
	// Read until the writer has published a thousand times more, whatever
	// the scheduler does: preemption bounds how long it can wait.
	first := c.Statistics().BytesReceived
	deadline := time.Now().Add(30 * time.Second)
	for {
		s := c.Statistics()
		if s.BytesReceived >= first+1000 {
			break
		}
		if time.Now().After(deadline) {
			close(stop)
			wg.Wait()
			t.Fatal("the writer published only", s.BytesReceived-first, "times in 30 s")
		}
		if s.BytesReceived != s.PacketsReceived || s.BytesSent != s.BytesReceived&^1 || s.BytesSent != s.PacketsSent {
			close(stop)
			wg.Wait()
			t.Fatalf("snapshot mixes publications: %+v", s)
		}
	}
	close(stop)
	wg.Wait()
}
