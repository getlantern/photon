# Opening packets on the socket reader: design

Status: prototyped and measured 2026-12-03, and again with a gated port and a sender-side relief 2026-12-20/21; not adopted (see "Results (2026-12-03)" and "Results (2026-12-20/21)"). Written 2026-12-03. Follows docs/SEAL_OFFLOAD.md, which moved the sending side's AEAD off its owner.

## Problem

With the socket writer (#118), sealing on it (#122), BBR's offload budget (#121) and ACKs written by the writer (#124), Bulk on a DigitalOcean c-4 at four Ps is at about 0.73× quic-go. The receiving owner is now the busiest goroutine, at about 0.92 busy (running, in syscalls, or ready to run). A CPU profile with each owner labelled splits its time:

| Share of the receiving owner | What |
|---|---|
| 20% | opening packets: header protection, packet-number decoding, AES-GCM (`openApplicationPathInto` → `OpenIntoScratch`) |
| 13% | stream frames (`handleStreamFrame`) |
| 11% | parsing frames |
| 9% | writing ACKs inline (since #124, on the writer) |
| 6% | allocating |

The socket reader that feeds it is about 0.36 busy. Opening is the largest single piece of the owner's work, and it is almost a pure function of the datagram and the connection's read keys.

## Idea

The reader opens a short-header packet speculatively, with a snapshot of the state the owner would use, and hands the owner the result along with the datagram. The owner checks that the snapshot still describes its state. If it does, the owner uses the result instead of opening the packet again. If not, it opens the packet as now, so a stale or failed speculation costs a little reader time and changes nothing.

quic-go opens packets on its connection's goroutine. Like sealing on the writer, this takes photon further than quic-go goes.

## Design

### What the owner publishes

For each connection that could use it, the owner publishes an **open snapshot**: an immutable value, replaced through an `atomic.Pointer` whenever any part of it changes. It holds:
- the current read keys (`applicationKeys.read`) and their key phase bit;
- for each path, the reference the packet-number decoding uses: `max(authenticatedExpected, received.Expected())`;
- a generation counter, raised on every replacement.

The owner republishes when the read keys or the key phase change, or when the decoding reference has moved far enough that a reader's decode could go wrong (below). It doesn't republish for every packet.

**The publication slot.** Each connection has one stable `openSlot` for its whole life, holding the `atomic.Pointer` to its current snapshot. The owner replaces the snapshot inside the slot; the slot itself never changes. A reader always loads the slot's current snapshot, so it sees a key update or a moved reference as soon as the owner publishes it, whatever the index holds.

**The connection-ID index** tells a reader which slot a datagram's destination connection ID belongs to. It changes whenever a connection is admitted or removed, or issues or retires a connection ID. A listener sees all of these under churn, so the index must not be copied whole for each change.

It is bucketed: 256 buckets chosen by a hash of the connection ID, each an `atomic.Pointer` to an ordinary copy-on-write map from connection ID to slot.
- **An update** copies only its bucket, so it costs about 1/256 of the owner's indexed IDs. The owner can also batch a turn's admissions and removals into one copy per bucket touched.
- **A reader's lookup** is a bucket load and a map index with the `string(cid)` key conversion the compiler doesn't allocate for. `sync.Map` would allocate on each lookup, because its keys are interfaces.

The reader already parses connection IDs to choose a shard (`s.shards.owner`), so this extends work it does. Each owner has its own index, for the connections it owns, and a removed connection's slot is cleared so a late lookup finds nothing to use.

### What the reader does

For a short-header datagram whose destination connection ID is in the index, the reader:
1. removes header protection with the snapshot's keys;
2. decodes the packet number against the snapshot's reference;
3. opens the payload into a pooled buffer of its own, leaving the datagram itself untouched.

It attaches the result to the `receivedUDP` it queues:
- the snapshot and its generation;
- the unprotected header;
- the truncated packet number and its length;
- the decoded packet number;
- the plaintext.

Anything else goes to the owner as now:
- long headers;
- unknown connection IDs;
- a key-phase bit that differs from the snapshot's;
- an AEAD failure;
- coalesced packets after the first.

A failed open is not counted against the integrity limit by the reader. The owner counts it when it opens the packet itself.

### What the owner checks

When `openApplicationPathInto` runs for a datagram that carries a result, it uses the result only if all of these hold:
- **The keys are the same.** The snapshot's read keys are `applicationKeys.read`, by pointer, and the phase bit matches. A key update since the snapshot means opening again.
- **The packet number is the same.** The owner decodes the truncated packet number against its own current reference, which is cheap, with no cryptography. It must give the same full number the reader used. If it doesn't, the reader's nonce was wrong, its result is discarded, and the owner opens the packet. Because the AEAD authenticated the packet under that number, a result that survives this check is exactly what the owner would have computed.
- **The packet is the one routed.** The connection, path and destination connection ID the owner routed the datagram to match the snapshot's.

Everything after opening stays on the owner, unchanged:
- the key-phase and previous-key checks;
- `numbers.first`, `numbers.largest` and `authenticatedExpected`;
- the integrity-limit accounting;
- frame parsing and dispatch.

The precomputed result replaces only the `open(k.read)` call. The `k.previous` and `k.next` attempts, which a key update needs, stay where they are.

### Staleness of the decoding reference

A packet number is decoded from its truncated form against the expected next number. The decode is right whenever the true number lies within half the truncated range of the reference: ±2^31 for a 4-byte packet number, ±128 for a 1-byte one. photon's peers mostly send 4-byte numbers under load, and the reference only moves forward.

The owner republishes the snapshot when its reference has moved a quarter of the smallest range in use (32 packets) since the last snapshot. That keeps a reader's decode right in the cases that matter, and the owner's own check above catches every other case.

### The plaintext buffer's lifetime

A result's plaintext is a pooled `readBuffer` (`MaxReceivedUDPPayload`, 2 KiB). Frames parsed from it borrow it, so it may go back to the pool only once nothing refers to it. The owner uses a result only where its own open would have decoded into storage that the packet's frames don't outlive: `decodeScratch` on the base path, `received.plain` on the path engine.

A receive path that keeps frames past the packet discards the result and opens the packet as now, with storage of its own. The case today is a multipath packet retained before its path activates (`retainMultipathBeforeActivationECN`, `path_pending.go`). So a pooled buffer is never referenced after the packet's handling ends.

**Release.** On the reuse paths the owner returns the buffer after the packet's frames are dispatched. A dropped datagram, or an owner stopping with results still queued, releases them with the datagrams, where `run`'s teardown already releases queued buffers.

### Memory

**The bound.** A result adds one 2 KiB buffer for as long as its datagram is held, so the extra memory is 2 KiB times the datagrams held at once. That is the sum of:
- each owner's receive-queue capacity: 1,024 on a listener, 256 on a dialed connection, 256 per shard;
- one in each reader's hands while it waits for queue room;
- the one the owner is handling.

So a listener can hold about 2 MiB more under full load, a dialed connection about 0.5 MiB, and an eight-shard listener about 4 MiB.

**Idle.** An idle connection's queue is empty, so it holds none. The pool may keep freed buffers until a garbage collection clears them, as `udpReadBuffers` already does.

**The rest.** The raw datagram stays as it is, for the fallback. Slots, snapshots and the index are small, replaced rarely, and freed when the connection goes.

### Where it applies

Only connections confirmed and past the handshake, on short-header packets, with application read keys. That covers the bulk of any transfer.

**Multipath paths** use the path's ID in the nonce, which the snapshot carries per path.

**Sharded datagrams.** The reader already chooses the shard (`s.shards.owner`), so it looks the connection ID up in that shard owner's index, and the shard's owner checks the result as any owner does.

**Forwarded datagrams** are different. The source owner decides to forward a datagram to a foreign owner later (`udp_server.go`, the forward-route lookup in `handleReceivedTouching`), and forwarding's provenance and destination checks stay on the owners. So a forwarded datagram is opened as now: the reader attaches no result to it, and a result on a datagram the source owner then forwards is discarded. Speculation for forwarded traffic would need snapshots published across owners, which is not part of this design.

## Expected effect

Opening, about 20% of the receiving owner, moves to the reader, taking the reader from about 0.36 to about 0.55 busy. The owner keeps a cheap check and the copy of a pointer.

The receiving owner would then be about 0.72 busy. Bulk would then be bounded by the sending owner (about 0.90) and by BBR's window, as before #124. So the expected gain is in the 5–10% range.

## Validation

1. **Correctness.**
   - **Differential.** A test feeds the same datagrams through both paths, opened on the reader and on the owner. It requires byte-identical plaintext, the same packet numbers, and the same connection state afterwards (largest numbers, ACK state, integrity counts). It covers both AEADs, multipath path IDs, and 1-, 2- and 4-byte packet numbers.
   - **Staleness.** Tests open with a deliberately stale snapshot across:
     - a key update (the phase changes and old keys expire);
     - a reference that has moved past the decode window;
     - a retired connection ID.

     In each case the owner must discard the result and open the packet itself.
   - **Forged packets.** An AEAD failure on the reader must leave the integrity counts to the owner.
   - **Churn.** A benchmark admits and removes connections on an owner with 10,000 indexed connection IDs. It requires the per-update publish cost to scale with a bucket, not the whole index, and lookups to stay allocation-free.
   - **Suites:** the suites under `-race` on Linux, where the reader runs.
2. **Throughput.**
   - The droplet scoreboard, as ratios to quic-go.
   - A labelled profile and a trace budget, to confirm what left the owner.
   - The WAN path shapes in Linux, since pacing and ACK timing depend on when the owner handles packets.
3. **Dropped** if Bulk doesn't move beyond the droplet's noise, as #120 was until its window fix.

## Alternatives considered

- **A pool of opening goroutines.** It would spread opening further, but it adds a hand-off and reordering for packets that are already in order. The reader has the room.
- **Opening in the owner but batching the AEAD calls.** The AES-GCM assembly is per packet already; batching would save only call overhead.
- **Leaving opening on the owner and taking stream-frame handling off it instead.** Stream frames touch stream state the application also reads. Opening touches nothing but its inputs.

## Open questions

1. **Republishing on reference movement.** 32 packets is a guess at the right granularity. A snapshot per GSO-sized burst might be cheaper. Measure the owner's publish cost.
2. **Coalesced datagrams.** Only the first packet is opened on the reader. Under load, coalescing happens only during the handshake, so this should cost nothing.
3. **The bucket count.** 256 buckets keep an update to under 1% of a 10,000-ID index. A listener holding far more connections might want more, or buckets that grow with the index. Measure with the churn benchmark.

## Results (2026-12-03)

**The prototype.** Branch `oor-scratch` is a measurement prototype, not the full design. It speculates only for an owner with exactly one connection (a dialed connection's own owner, such as Bulk's receiver) on path zero, so it needs no connection-ID index. A datagram for any other connection would just fail to authenticate on the reader.
- **It follows the design:** a per-connection slot and snapshot (read keys, phase, decoding reference, connection-ID length), republished when the keys or phase change or the reference moves 32 packets.
- **The reader** opens into a pooled `readBuffer`.
- **The owner** uses the result only after checking the keys (by pointer), the phase, the datagram's identity and a re-decode of the truncated packet number. It skips results on the retaining paths (`dst == nil`).

**Use.** The reader's result was used for 97% of Bulk's received packets, with no rejected speculation. A first version kept a pointer to the queued datagram's result, which moved every `receivedUDP` to the heap and doubled allocations. Keeping the result by value on the connection fixed it.

**Opening left the owner.** A trace at four Ps shows the shift:

| Busy, four Ps | `main` | prototype |
|---|---|---|
| receiving owner, running | 0.81 | **0.69** |
| socket reader, running | 0.08 | 0.30 |
| sending owner, running | 0.89 | 0.87 |

**Throughput, DigitalOcean c-4, four Ps, interleaved with `main`; medians:**

| | `main` | prototype | quic-go |
|---|---|---|---|
| Bulk, 30x, 5 rounds | 304 MB/s (294–322) | 323 MB/s (290–331), +6%, overlapping | 423 MB/s |
| 100 connections, 3 rounds | 302 MB/s, 12.7 CPU-ns/B | 288 MB/s (−5%), 13.3 CPU-ns/B (+4%) | |
| RPC, 3 rounds | 136.2 µs, 199 CPU-µs | 140.1 µs (+3%), 206 CPU-µs (+3.5%) | |

**Why.** With opening off it, the receiving owner is no longer the busiest goroutine. The sending owner, at about 0.90 busy, bounds Bulk again, as the "Expected effect" section foresaw, so Bulk could gain only a few percent, within the droplet's noise. Meanwhile the reader's extra work costs CPU in the other rows. The pooled buffer, the speculative open, and the snapshot loads add to every packet, with no throughput to gain where the receiver isn't the limit.

**Later measurement (2026-12-12).** The "sending owner bounds Bulk" reading above wasn't confirmed. Cutting the sending owner's work by about 6% gained nothing measurable, with or without this prototype, while this prototype on its own gave a consistent +5%. [BULK_LINUX.md](BULK_LINUX.md) has the details. It also found that the prototype saves the receiving owner only about half the opening cost it moves.

**Decision.** It isn't adopted now, and the prototype stays unmerged. Its +5% on Bulk clears the validation rule above, but it costs 3–5% on RPC and 100 connections, so it isn't a net win yet. It is the same position sealing on the writer was in before #121: the work it removes is real. What bounds Bulk is still open (BULK_LINUX.md). Before it's revisited, the RPC and many-connection overhead needs its own fix: skipping speculation for small datagrams, or when the owner isn't busy, would be the first things to try. (Tried 2026-12-20/21; see the next section.)

## Results (2026-12-20/21)

**What changed since 2026-12-03.** #196 raised BBR's window gain on paths under a millisecond, and a scheduler trace then showed the receiving owner saturated, with its reader blocked on a full queue. This section's experiments started from that.

**A gated port** (branch `open-on-reader-gated`) adds the gate the decision above asked for. The reader speculates only when:
- the datagram is at least 1,000 bytes;
- the owner is busy, a flag the owner sets while it has datagrams queued;
- the owner serves a sole connection on path zero.

It opened about 70% of Bulk's packets, with none rejected.

**Alone, it moved the bound rather than removing it.** Against `main` 002bc3e, 9 rounds:
- Bulk −1.1%, CPU per byte +4.6%, RPC +2.8%.
- In a trace, the receiving owner gained slack (it waited 0.114 s, against 0.044 s before), and the sending owner rose to about 93% busy.

**With the sending owner relieved too, Bulk moved.** The two owners bound Bulk jointly ([RECEIVE_FAST_PATH.md](RECEIVE_FAST_PATH.md#stage-3-relieving-both-owners-together), stage 3), so the sending side needed its own relief:

| Against `main` 002bc3e, 9 rounds | Bulk | CPU per byte |
|---|---|---|
| The gated port alone | −1.1% | +4.6% |
| A scratch with no copy on stream writes, alone | +1.6% | not recorded |
| Both | **+6.0%** | not recorded |

**A real sender relief cost CPU.** Branch `sender-copy-off-owner`:
- **What it does:** large writes are copied into frame-sized chunks on the writer's goroutine. The owner commits the chunks as frames' storage, and acknowledged buffers come back through a per-connection pool.
- **Alone:** Bulk −0.9%, CPU per byte +2%.
- **With the gated port:** Bulk −1.2%, CPU per byte +4.8%.
- **With the gated port and host pacing at twice BBR's rate** (later #198): Bulk +3.4%, CPU per byte +3.4%.
- **The same pair with no pacing or window limit at all:** Bulk +5.7% (about 0.95× quic-go), CPU per byte +3.8%.

Together, the pair was worth about 1.5% on Bulk beyond what pacing gave (+3.4% with 2× host pacing, against +1.9% for 2× host pacing alone, #198's measurement). Against the same baseline its CPU cost is about +7% per byte: pacing alone cut CPU per byte by 3.5% (#198), and the pair with pacing added 3.4% over unpaced `main`, so 1.034 / 0.965 ≈ 1.07.

**Re-measured at `main` 3f9aa45 (2026-12-21).** Both branches were rebased onto `main`, which now includes #198's pacing. This ran on a new c-4 droplet, 15 rounds:

| Workload | Throughput or latency | CPU |
|---|---|---|
| Bulk | +0.5% (381.5 vs 379.6 MB/s), within noise | **+5.3%** per byte |
| 100 connections | −0.3% | +2.1% per byte |
| RPC | **+2.7%** latency (131.5 vs 128.1 µs) | +2.1% per RPC |
| Handshake | +0.8% p50 | +0.4% |

**Decision: not adopted.**
- **No throughput left to win:** #198's pacing took the throughput the pair had been working around, so the pair now buys nothing on Bulk.
- **Its costs remain:** moving the opening and the write copy onto other goroutines adds CPU on every workload and latency to RPC.
- **The gate didn't help:** the size and owner-busy gates didn't remove the RPC cost the 2026-12-03 decision asked them to. The gated port alone, against 002bc3e, cost RPC +2.8%. The 3f9aa45 run above measures both branches together, so it doesn't separate the gate's cost from the write copy's.

Both branches are kept unmerged on origin, rebased onto 3f9aa45: `open-on-reader-gated` (bd5b70b) and `sender-copy-off-owner` (a610270). Revisit only if the remaining Bulk gap (≈0.91× quic-go at c3b1031, [RECEIVE_FAST_PATH.md](RECEIVE_FAST_PATH.md)) turns out to be the owners' CPU and not something structural, and with a design that removes work rather than moving it.

