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

quic-go builds and seals packets on one goroutine per connection too. It isn't overlapping anything photon doesn't. Its per-packet path is shorter.

### Ruled out

- **Draining before acting.** quic-go's run loop handles everything queued before it sends, so its per-event costs spread over bigger batches under load. Raising photon's receive burst (`maxReceiveBurst`) from 16 to 256 gave only −2.3% CPU per byte in Bulk and −1.6% for 100 connections.
- **Offloading the system calls.** A writer goroutine (docs/PIPELINED_SENDS.md) took `sendmsg` off the owner and gave no gain. Moving more work off the owner is left until the owner's own path is shorter (below).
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

It showed no gain in Docker, whose run-to-run noise (±7–10%) is larger than the 5% it can save. The droplet is the test.

### 2. Gate `Router.Sync` on a revision

`Router.Sync` already skips when its snapshot matches: same local-ID owner, highest sequence and active count for each path. It still prunes forward routes and takes the multipath map lookups on every call.

- **The change:** a connection-level revision, bumped wherever the snapshot's inputs change (local IDs issued or retired, paths added, replaced or abandoned). `nextBatchPacket` calls `Sync` only when the revision has moved since the last.
- **The ordering rule is unchanged:** a packet advertising a new connection ID is built after the issue that bumped the revision, so the router still holds the ID first.
- **Verification:** as in item 1, a test-only flag that runs the full comparison anyway and panics if it would have changed something.

### 3. Make the transport's `sent` map a ring

Packet numbers in a number space only increase (gaps are skips), as in recovery's `packetLedger`, which #92 changed from the same kind of map to a ring.

- **`numberSpace.sent`:** becomes a ring of `*sendItem` indexed by packet number, with nil for skipped or removed numbers.
- **`untracked`:** becomes a sorted run of numbers, visited by the ACK's ranges instead of by ranging over the map. Numbers arrive in ascending order in practice: recovery declares packets lost oldest first and stops at the first one still in flight. An insert that keeps it sorted covers the case where they don't.
- **Bound:** the ring's span is bounded as the ledger's is, so a long-lost packet that holds its slot is evicted by the existing history limits rather than letting the ring grow.

### 4. Keep ECN evidence in the ledger

A packet's marking and send time are in its ledger slot already.

- **`ecnPending`:** keeps only packets that left the ledger without an ACK: those declared lost, and evicted pure ACKs. Those are the ones whose late ACKs it exists for, and the existing reclaim rules apply to them unchanged.
- **The common path (sent, then acknowledged):** touches no map.
- **`CanMarkECN`:** counts the ledger's marked packets plus the map's.

### 5. Settle closed loss runs

A run of lost records followed by an acknowledged one can't grow. Its span can't widen afterwards either: a late ACK can only split it.

- **`detect`:** evaluates the runs that contain this event's newly lost packets, walking each from its records to its barriers, instead of walking the history. Its trimming of a reported run is unchanged.
- **Semantics:** a run that wasn't reportable when its packets were declared lost isn't re-examined later. That's the RFC 9002 §7.6.2 evaluation: at loss declaration, against the duration then.
- **Cost:** what this event declared lost, not the history's length.

## Validation

- **Each item is its own PR**, measured on the droplet against main: owner µs per packet, then the scoreboard over five interleaved rounds.
- **A PR that saves nothing measurable is closed,** however clean the profile looks. That has happened before (docs/PIPELINED_SENDS.md, the stream-priority and reset-index branches).
- **Items 3–5 change recovery's bookkeeping,** so they also run the loss matrix (`BenchmarkLossMatrix`) and the existing ECN, persistent-congestion and late-ACK tests. A fuzz test checks each new structure against the map it replaces.

**Expected:** items 1–5 remove at most the 0.87 s identified, 24% of the owner's time, so Bulk could gain up to about 30% on the droplet. The packet-building tail (1.47 s) is the next target, profiled again once these are in.
