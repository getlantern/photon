# The sender's owner: design

Status: proposal, for review before code. Written 2026-12-01.

## Problem

After #101–#105, the Linux scoreboard on a c-4 droplet (4 dedicated vCPUs; main 9bcaafc, five interleaved rounds, medians) reads:

| Row | photon | quic-go |
|---|---|---|
| Bulk | 178.5 MB/s, 12.36 cpu-ns/B | 394 MB/s, 8.28 cpu-ns/B |
| 100 connections | 228 MB/s, 15.61 cpu-ns/B | 321 MB/s, 10.96 cpu-ns/B |
| RPC | 151 µs | 112 µs |

Throughput times CPU per byte gives the cores each keeps busy: about **2.2 of 4** for photon in Bulk, and **3.3** for quic-go.

**One goroutine caps photon's throughput: the sending socket's owner** (`UDPServer.run`). A Bulk profile with each owner and reader goroutine labelled (`pprof.SetGoroutineLabels`, ten iterations, 3.73 s) gives:

| Goroutine | CPU |
|---|---|
| sender's owner | **3.65 s**, about 98% of a core |
| receiver's owner | 2.33 s |
| readers | 1.0 s |

The rest of the pipeline waits on the sender's owner, so throughput is one over its time per packet: about **7.7 µs** per data packet here.

quic-go also builds and seals each connection's packets on one goroutine, its run loop. It does overlap more than photon: its send queue (`sendQueue.Run`, `send_queue.go`) writes them with `sendmsg` on a goroutine of its own. But an equivalent writer for photon took `sendmsg` off the owner and gave no gain (below). The measured difference is the length of the per-packet path on the goroutine that builds packets.

### Ruled out

- **Larger receive bursts, at the time.** quic-go's run loop handles up to 32 queued packets before it sends (`maxPacketsToProcess` in the pinned v0.65.0's `connection.go`), against photon's 16 (`maxReceiveBurst`). Raising photon's to 64 then gave less still, and to 256 only −2.3% CPU per byte in Bulk and −1.6% for 100 connections.

  This changed once the receive path got cheaper (the receive diets and fast path, #182–#187). On 2026-12-19, 64 as built (with the early ends below) gave Bulk +3.3% and 100 connections +4.2% over nine rounds, with CPU per byte −5.9% and −6.3%. RPC, handshake and the stream echo were flat or better. A plain 64 without them measured more in five rounds (Bulk +4.8%, 100 connections +7.4%), but regressed nothing only once the early ends were tuned. It is now 64. A burst ends early after an ack-eliciting application packet that arrives out of order or marked CE. It is capped at 16 for a connection still acknowledging every second packet, for the handshake spaces, and for bursts delivering DATAGRAM frames or raw packets. A long header uses 4 units of the 64 but one of a 16 cap (`udp_server.go`).
- **Offloading the system calls, as quic-go's send queue does.** A writer goroutine (docs/PIPELINED_SENDS.md) took `sendmsg` off the owner and gave no gain. Moving more work off the owner is left until the owner's own path is shorter (below).
- **Earlier experiments:** more congestion window, NewReno, and larger receive batches (docs/LINUX_IO.md).

### Where the sender's owner spends its time

| Part | CPU (of 3.65 s) | Notes |
|---|---|---|
| Building packets (`nextBoundMultipathPacket`) | 1.47 s | sealing is 0.43 of it |
| Processing ACKs (`receiveReliableACK`) | 0.56 s | |
| `sendmsg` | 0.55 s | |
| `Router.Sync` | 0.31 s | runs for each packet that joins a send batch |
| Copies (`memmove`) | 0.25 s | |

Apart from system calls, AES and copies, no function's own time passes 0.12 s. The rest is a long tail: each per-packet feature (multipath paths, ECN, persistent-congestion history, pacing, stream priority, MTU and migration probes, statistics) costs a little on every packet.

Two parts of that tail are work quic-go doesn't repeat per packet, and they're well defined. Together they're 0.87 s, 24% of the owner's time:

**`Router.Sync`, 0.31 s.**
- `nextBatchPacket` calls it before each packet joins a batch: a packet can advertise connection IDs, and the router must hold them first.
- Its single-path check is cheap. But its deferred `resetTokenIndex.sync` (0.18 s) isn't gated by that check: on every call it ranges over the peer IDs' `active` map, paying the runtime's random iteration start, to rebuild a token list that hasn't changed.
- quic-go updates its routing when a connection ID is issued or retired, and at no other time.

**ACK processing, 0.56 s** (quic-go's `handleAckFrame` is about a fifth of photon's in a Docker comparison):
- **`acknowledgeItems`, 0.24 s:**
  - a lookup and a delete in the number space's `sent` map for each acknowledged packet (map deletes alone are 0.13 s);
  - a range over the whole `untracked` map on every ACK.
- **`OnACKInto`, 0.22 s:**
  - `ackECN` (0.11 s) looks up and deletes each acknowledged packet in `ecnPending`, a map that duplicates the marking and send time the packet's ledger slot already holds;
  - `numberSet.covered` (0.05 s).
- **`congestionHistory.detect`, 0.05 s:** walks the history once the newest loss is more than the persistent-congestion duration after its front. A lost record at the front isn't trimmed until a late ACK, a report or the history's bound removes it.

## Design

Each change keeps its behaviour and removes repeated work. Each is measured on the droplet as **the sender's owner's µs per data packet** (labelled profile), not only throughput: that metric isolates the change from the run-to-run noise of the other goroutines.

### 1. Sync reset tokens only when the peer IDs change

**Rebase the shelved branch `reset-index-sync` (b0605e3).**
- `peerIDs` carries a generation that every change to `active` bumps (`setActive`, `deleteActive`, `clearActive`, and `receiveNew`'s replacement).
- A one-path connection remembers the index, peer IDs and generation it last synced from, and `resetTokenIndex.sync` returns at once when they match.
- **Verification:** tests set `verifyResetSync`, which runs the skipped scan anyway and panics if the tokens differ. So the whole transport suite checks that no change misses the generation.

**Result** (#107): on its own it saved nothing. Every packet sent wrote the current peer ID back with `used` set, bumping the generation, so the skip missed on 44% of syncs. Writing the ID only on its first use fixed that: the skip now hits on all but a handful.

**Droplet:**
- Bulk +3.5%;
- 100 connections −4.8% CPU;
- RPC −3.9% latency;
- the owner's CPU −4.8%.

### 2. Gate `Router.Sync` on a revision

`Router.Sync` already skips when its snapshot matches: same local-ID owner, highest sequence and active count for each path. It still prunes forward routes and takes the multipath map lookups on every call.

- **The change:** a connection-level revision, bumped wherever the snapshot's inputs change: local IDs issued or retired, and paths added, replaced or abandoned.
- **Where the gate goes:** inside `Router.Sync`, which returns before its routing work when the revision matches the route's. Each packet reaches `Sync` twice, before it joins a batch (`nextBatchPacket`) and again after it's built (`syncAt` → `ServerEndpoint.sync`, `endpoint.go:257`), so a gate in one caller would leave the other. The deferred reset-token sync keeps its own gate, the peer-ID generation (item 1), so it still runs after a packet's construction changes the peer IDs.
- **The ordering rule is unchanged:** a packet advertising a new connection ID is built after the issue that bumped the revision, so the router still holds the ID first.
- **Verification:** as in item 1, a test-only flag that runs the full comparison anyway and panics if it would have changed something.

### 3. Make the transport's `sent` map a ring

Packet numbers in a number space only increase (gaps are skips), as in recovery's `packetLedger`, which #92 changed from the same kind of map to a ring.

- **`numberSpace.sent`:** becomes a ring of `*sendItem` indexed by packet number, with nil for skipped or removed numbers.
- **`untracked`:** becomes a sorted run of numbers, visited by the ACK's ranges instead of by ranging over the map. Numbers arrive in ascending order in practice: recovery declares packets lost oldest first and stops at the first one still in flight. An insert that keeps it sorted covers the case where they don't.
- **Bound:** `reclaimSent`'s limit bounds the entries, not their span: one old entry can stay while newer ones come and go. As `packetLedger.add` does, a ring that would span more than its limit spills its oldest entries into an ascending slice, `old`. Lookups check `old` only for numbers below the ring. No mapping is dropped: an in-flight item keeps its entry until its ACK or loss settles it, as today.

**Result:** shelved (branch `sent-ring`). It cut the sender's owner by 2.6% (3.42 → 3.33 s), but the scoreboard moved within its noise: Bulk +1.1% with overlapping runs, and RPC CPU +3% with identical allocations.

### 4. Keep ECN evidence in the ledger

A packet's marking and send time are in its ledger slot already.

- **`ecnPending`:** holds the evidence of every marked packet that isn't in the ledger, as it does now for all of them. A packet's evidence moves in when it leaves the ledger without an ACK:
  - declared lost;
  - evicted as a pure ACK;
  - removed by `ResetForPathChange`, with `currentPath` false as today.

  It goes straight in for a marked packet never put in the ledger: a pure ACK sent while the ledger was full. The existing reclaim rules apply unchanged. `TestECNSentMigrationCumulativeFeedback` and the reclaim tests cover these paths.
- **The common path (sent, then acknowledged):** touches no map.
- **One way in:** every reader and writer of evidence goes through accessors on `packetSpace` (get, put, delete, count, iterate), which check the packet's ledger slot and then the map. That covers `ackECN`, `RejectECNMarking` (whose latest packet is normally still in the ledger, so it must clear the slot's marking), `reclaimECN`, the batch rollback and `ResetForPathChange`'s carry-over. Callers keep today's logic.
- **Capacity:** `CanMarkECN` and `reclaimECN`'s scan threshold both use the combined count, ledger slots plus map. Otherwise, with capacity 2, one marked packet in flight and one lost would block marking while reclaim, seeing one map entry, never scanned.

### 5. Summarise loss runs instead of walking them

**`detect`'s answer, and its trimming, stay exactly as now.** That includes `TestPersistentDurationAndEndpoints`: a run that wasn't reportable becomes so when the duration (three PTOs, from the current RTT) shrinks. The change is how often the walk runs.

**Run summaries.** A run is a maximal stretch of lost records between today's barriers: an unresolved or acknowledged record, or one sent before RTT was sampled. Each run keeps, on its first and last records:
- links to each other;
- the earliest and latest send times of its sampled, ack-eliciting records.

**Merging.** When `lost` marks a record, its neighbours' summaries give the runs on either side in O(1). Merging them is constant work, so declaring losses one at a time costs O(1) each, never a re-walk of the run they extend.

**Removing a record from the middle merges too.** `forget` does this when a batch's send is rolled back (`CancelSentRange`) or a large packet is rejected. If the removed record was a barrier between two lost runs, they join without any new loss: two single-record runs 10 ms apart become one that a 6 ms duration reports. So `forget` merges its neighbours' runs the same way, in O(1), and raises `maxSpan`.

**An upper bound on any run's span.** `maxSpan` is raised whenever a merge produces a longer run. A late ACK that splits a run, or trimming that drops one, only shortens runs, so it leaves `maxSpan` high rather than wrong. Every event that can lengthen a run (a loss, or a removal that joins two) updates it.

**`detect`** returns false at once while `maxSpan` ≤ duration. Otherwise it runs today's exact walk, which reports and trims as now, or recomputes `maxSpan` exactly. Walks that report nothing therefore need a stale bound (from a split or a trim) and a duration that then drops below it. Each one resets the bound, so they can't repeat back to back.

**Fallbacks:**
- A late ACK that splits a run rebuilds the two halves' summaries by walking just that run. Late ACKs of lost packets are rare.
- A clock regression (`h.regressed`) keeps today's always-walk behaviour, as the current shortcut does.

**Verification:** a fuzz test drives random sends, losses, late ACKs, discards, `forget` removals (as rollbacks and rejections make them) and durations through the summarised history and the current one side by side. It requires the same `detect` results and the same records left.

## Validation

- **Each item is its own PR**, measured on the droplet against main: owner µs per packet, then the scoreboard over five interleaved rounds.
- **A PR that saves nothing measurable is closed,** however clean the profile looks. That has happened before (docs/PIPELINED_SENDS.md, the stream-priority and reset-index branches).
- **Items 3–5 change recovery's bookkeeping,** so they also run the loss matrix (`BenchmarkLossMatrix`) and the existing ECN, persistent-congestion and late-ACK tests. A fuzz test checks each new structure against the map it replaces.

**Expected:** items 1–5 remove at most the 0.87 s identified, 24% of the owner's time, so Bulk could gain up to about 30% on the droplet. The packet-building tail (1.47 s) is the next target, profiled again once these are in.

## Results and findings (2026-12-03)

Each figure is from a DigitalOcean c-4 droplet against the `main` of the time. Bulk was run at `-benchtime 30x` where the gain grows with transfer length.

### The items

| Item | Outcome |
|---|---|
| 1. Reset-token sync | **#107**: Bulk +3.5%, 100 conns −4.8% CPU. On its own the generation cache missed 44% of syncs, because every send rewrote the current peer ID; writing it only on first use fixed that. |
| 2. `Router.Sync` gate | Not built: after #107 it was about 2% of the owner. |
| 3. `sent` ring | Within noise alone (owner −2.6%). Merged in **#111** with item 4 and a path-zero cache. |
| 4. ECN evidence in the ledger | **#111** (with item 3 and the path-zero cache): 30x Bulk +7.9%; scoreboard Bulk +4.5%, −2.6% CPU. |
| 5. Loss-run summaries | **#110**: once an old lost record pinned the history's front, every loss walked up to six ledgers' worth of records, 11% of the owner in a 30x run. 30x Bulk +6.7%. |

Two more came out of re-profiling:
- **#109** builds a batch's further packets without repeating their setup (docs/BATCH_BUILD.md).
- **#112** keeps a bulk sender's queue uniform without rescanning it. Selection with 1,024 items queued went from 8 µs to 54 ns.

**Lesson: bundle small items.** Below about 5% of the owner, a change was invisible on the droplet alone. Items 3 and 4 and the path-zero cache, each 1–5%, were clear together.

### A writer goroutine for `sendmsg`

quic-go writes from a goroutine of its own (`sendQueue.Run`). Photon's equivalent (docs/PIPELINED_SENDS.md) was tried three times and never paid. Hardware counters (`perf stat`) show the writer variant running 6.9% more instructions for the same bytes, at an unchanged process-wide IPC (0.88). The extra cost is mostly extra work.

That doesn't rule out some cross-core cache traffic. An aggregate IPC can hide coherence stalls behind a different instruction mix, and the droplet's VM doesn't expose the counters `perf c2c` needs. But the instructions themselves account for most of the extra cycles:
- **`prioritizedStreamIndex`, a third of it.** With the owner no longer blocked in `sendmsg`, the queue runs deeper, and the index rescanned it on every append. That's fixed in #112.
- **Handoff and scheduling.**
- **Extra receive-side work.**

With the writer and #112 together, the sending owner is no longer saturated (82%) and the process keeps only 2.4 of 4 cores busy, yet throughput matched `main`. A fourth try, after #113 stopped the kernel's drops, gained 7.6% on Bulk and shipped (docs/PIPELINED_SENDS.md, "Results").

### What limits it then

| Experiment (with the writer and #112) | Result |
|---|---|
| Twice the congestion window | No gain, more CPU per byte. |
| NewReno instead of BBR | −17% throughput, +21% CPU per byte. |
| No pacing | +8.5% (+1% on `main`, where the owner is saturated). |
| quic-go's pacing burst, `max(2 ms × rate, 10 packets)` with no cap, instead of photon's `min(max(1 ms × rate, 2 packets), 64 KB)` send quantum | The same as no pacing. Against `main`: +4.3% throughput for about +4% CPU per byte. |

**The limits come in layers.** The sending owner's CPU binds first. Once it's freed, the 64 KB pacing bucket binds. Neither change is worth taking for about 4% on loopback: the writer adds complexity, and larger bursts mean burstier sending on real paths.

### Socket buffers

quic-go asks for 7 MiB `SO_RCVBUF` and `SO_SNDBUF` on every socket, forcing them on Linux when privileged. Photon set neither, so it ran on the kernel's 212,992-byte default. That's under a millisecond of a bulk transfer.

The kernel's `RcvbufErrors` over one 30x Bulk run:

| | Datagrams dropped |
|---|---|
| photon | **10,784 of 1.58M** |
| photon with #113 applied | **0** |
| quic-go | **0** |

#113 gives Bulk +10% and −7% CPU per byte.

### Where it stands

**Photon against quic-go.** Absolute MB/s varies by about ±10% between droplets, which land on different hosts, so compare ratios measured on one droplet. Photon's Bulk was about 0.52× quic-go's there before #113, and about 0.56× with it: the buffers removed the drops, not the gap. In Docker on a fast host the two are at throughput parity.

The scoreboard harness drives both identically. With #113 applied, so does the socket setup: GSO, ECN, DF, `recvmmsg` and 7 MiB buffers. On `main` before #113, photon still runs on the kernel's default buffers.

**The packet-building path** is about at parity with quic-go's `appendOneShortHeaderPacket`, as is recording sent packets.

**What remains** is that photon's sending owner also does:
- application write turns, copying into the send buffer, 13% of it;
- `sendmsg`, 26%;
- ACK handling, at about twice quic-go's cost.
