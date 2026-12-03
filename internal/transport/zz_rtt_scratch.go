package transport

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/getlantern/photon/internal/wire"
)

// Scratch: per-packet stage times for sampled server packet numbers, and
// reader-to-owner queue delay per side. Never merge.
const rttSample = 128

var rttMu sync.Mutex
var rttEntries = map[uint64]*[8]time.Time{}
var rttPending5, rttPending7 []uint64
var rttQueue [2][]time.Duration

func rttStage(pn uint64, stage int) {
	if pn%rttSample != 0 {
		return
	}
	now := time.Now()
	rttMu.Lock()
	e := rttEntries[pn]
	if stage == 1 {
		e = new([8]time.Time)
		rttEntries[pn] = e
	}
	if e != nil && e[stage].IsZero() {
		e[stage] = now
		if stage == 4 {
			rttPending5 = append(rttPending5, pn)
		}
	}
	rttMu.Unlock()
}

// rttAcked marks the sampled packets up to largest at stage, 5 (ACK built) or 7 (ACK processed).
func rttAcked(largest uint64, stage int) {
	now := time.Now()
	rttMu.Lock()
	list := &rttPending5
	if stage == 7 {
		list = &rttPending7
	}
	kept := (*list)[:0]
	for _, pn := range *list {
		if pn <= largest {
			if e := rttEntries[pn]; e != nil {
				e[stage] = now
				if stage == 5 {
					rttPending7 = append(rttPending7, pn)
				}
			}
			continue
		}
		kept = append(kept, pn)
	}
	*list = kept
	rttMu.Unlock()
}

func rttQueued(client bool, d time.Duration) {
	side := 0
	if client {
		side = 1
	}
	rttMu.Lock()
	if len(rttQueue[side]) < 1<<20 {
		rttQueue[side] = append(rttQueue[side], d)
	}
	rttMu.Unlock()
}

func ackLargest(f wire.Frame) (uint64, bool) {
	switch a := f.(type) {
	case wire.AckFrame:
		return a.Ranges[0].Largest, len(a.Ranges) > 0
	case wire.PathAckFrame:
		return a.Ranges[0].Largest, len(a.Ranges) > 0
	}
	return 0, false
}

func pct(d []time.Duration) string {
	if len(d) == 0 {
		return "n=0"
	}
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	q := func(p float64) time.Duration { return d[int(p*float64(len(d)-1))] }
	return fmt.Sprintf("n=%d p10=%v p50=%v p90=%v p99=%v", len(d), q(.1), q(.5), q(.9), q(.99))
}

// ScratchRTT reports and resets the stage breakdown.
func ScratchRTT() string {
	rttMu.Lock()
	defer rttMu.Unlock()
	names := []string{"", "built", "written", "", "client-handled", "ack-built", "", "ack-processed"}
	var parts [8][]time.Duration
	full := 0
	var have [8]int
	for _, e := range rttEntries {
		for i := range e {
			if !e[i].IsZero() {
				have[i]++
			}
		}
		if e[1].IsZero() || e[4].IsZero() || e[5].IsZero() || e[7].IsZero() {
			continue
		}
		full++
		if !e[2].IsZero() {
			parts[2] = append(parts[2], e[2].Sub(e[1]))
			parts[4] = append(parts[4], e[4].Sub(e[2]))
		} else {
			parts[3] = append(parts[3], e[4].Sub(e[1]))
		}
		parts[5] = append(parts[5], e[5].Sub(e[4]))
		parts[7] = append(parts[7], e[7].Sub(e[5]))
		parts[0] = append(parts[0], e[7].Sub(e[1]))
	}
	out := fmt.Sprintf("sampled=%d complete=%d stages=%v\n", len(rttEntries), full, have)
	out += "  built→client-handled (inline writes): " + pct(parts[3]) + "\n"
	for _, i := range []int{2, 4, 5, 7} {
		out += fmt.Sprintf("  %s→%s: %s\n", names[prevStage(i)], names[i], pct(parts[i]))
	}
	out += "  total built→ack-processed: " + pct(parts[0]) + "\n"
	out += "  queue reader→owner server: " + pct(rttQueue[0]) + "\n"
	out += "  queue reader→owner client: " + pct(rttQueue[1])
	rttEntries = map[uint64]*[8]time.Time{}
	rttPending5, rttPending7 = nil, nil
	rttQueue = [2][]time.Duration{}
	return out
}

func prevStage(i int) int {
	switch i {
	case 2:
		return 1
	case 4:
		return 2
	case 5:
		return 4
	}
	return 5
}
