# Batch-invariant packet setup: design

Status: proposal, for review before code. Written 2026-12-01. It follows docs/SENDER_OWNER.md.

## Problem

The sending socket's owner goroutine caps photon's Bulk throughput (docs/SENDER_OWNER.md). It spends about **6.1 µs per data packet**.

**Measurement:** a DigitalOcean c-4, main 5ecac24, Bulk run 30 times with owner goroutines labelled: 221 MB/s, about 1.4 million data packets. The owner used 8.66 s:

| Part | s | µs per packet | Notes |
|---|---|---|---|
| `sendmsg` | 1.79 | 1.27 | |
| Sealing (`SealPathIntoScratch`) | 0.99 | 0.70 | AES-GCM and header protection |
| Recording the packet (`recordSent` → `recovery.OnSent`) | 0.44 | 0.31 | ledger, history, ECN |
| Frames and copies (`StreamFrame.Append`, `memmove`) | ~0.25 | ~0.18 | |
| **Setup repeated for every packet** | **~1.1** | **~0.8** | below |
| Processing ACKs and other datagrams | 2.04 | 1.45 | |
| Application write turns (`parkedCommand.run`) | 0.72 | 0.51 | copying into the send buffer |
| Rest of the loop | ~1.3 | ~0.9 | |

**Small cuts don't show.** docs/SENDER_OWNER.md cut items one at a time. Only #107, about 5% of the owner, showed end to end (+3.5% Bulk). Several smaller cuts all stayed within the droplet's noise:
- a ring for the transport's `sent` map (2.6% of the owner);
- caching path zero;
- publishing statistics once per batch;
- a larger receive burst.

So what remains needs a structural change that removes a larger share at once.

## What repeats per packet

A batch is built by `extendBatch` calling `nextBatchPacket` once per packet. Each call walks the whole chain that a lone packet takes, and every layer re-derives state that can't change within the batch:

- **`nextBatchPacket`:**
  - `refreshForwardPublication`;
  - `Router.Sync` before the packet, and `syncAt` → `ServerEndpoint.sync` → `Router.Sync` again after it (0.33 s together).
- **`nextBoundMultipathPacket`:**
  - the pending-write, closing, `check()` and confirmation checks;
  - `updateKeysBeforeLimit`;
  - `only()`, and `prepareBoundPath` with its `abandoned` and peer-ID map lookups;
  - `nextBoundProbe`'s migration checks and `retireMigrationReservations` (0.09 s).
- **`nextMultipathPacket`:** the same pending-write, `check()`, confirmation and key checks again, then the path lookup again.
- **`nextPacketOnPathSelection`:**
  - `check()` a third time;
  - the path, `abandoned` and peer-ID lookups;
  - the migration-candidate and MTU-validation gates;
  - the PATH_RESPONSE, ACK-path and probe checks;
  - `mtuProbeDue`;
  - after the packet: `arm` (the path's timer) and `publishStatistics`.

The function's own time (0.34 s) is spread over dozens of lines, 10–30 ms each.

Between `nextBatchPacket` (3.17 s) and the packet's construction in `nextPacketOnPathSelection` (2.73 s), the layers alone cost 0.44 s. Inside it, the repeated gates, lookups, timer arming, ECN marking choice, pacing check and statistics cost about another 0.6 s. That's roughly **1.1 s, 13% of the owner**.

**quic-go repeats less.** It also builds packet by packet: `sendPacketsWithGSO` in the pinned v0.65.0 calls `appendOneShortHeaderPacket` per packet. But the loop's only checks between packets are:
- `SendMode` (congestion and pacing);
- `ECNMode`;
- whether the last packet was full-size;
- whether the buffer has room.

The packet size is read once per batch (`maxPacketSize`), and there's one path, so nothing about the path is looked up again.

## Plan

### Phase 0: measure the ceiling before building anything

The ~13% estimate comes from a profile. docs/SENDER_OWNER.md showed that profile shares overstate end-to-end gains: two cuts worth a few percent of the owner vanished entirely. So the first step is a benchmark-only bypass, never merged. Inside an open batch it:
- reuses the first packet's path, path state, peer ID, network tuple and payload limit instead of looking them up again;
- skips the repeated pending-write, `check()`, confirmation, key, migration-probe and MTU-probe gates;
- skips `Router.Sync`, `syncAt`, `arm` and `publishStatistics` per packet, doing each once when the batch closes.

The bypass is unsafe in general. It's run only on the Bulk benchmark, where none of the skipped conditions change mid-batch.

**Decision rule:** droplet A/B, owner time from a labelled profile, then five interleaved scoreboard rounds.
- If the bypass gains less than 5% Bulk throughput, the design stops here. The remaining gap is then the essential per-packet work (sealing, recording, `sendmsg`, ACK processing), and closing it means making that work cheaper rather than skipping setup.
- If it gains 5% or more, Phase 1 builds the safe version.

### Phase 1: a batch context

**When a batch opens,** after its first packet is built the ordinary way, `extendBatch` captures what that packet's construction established, in a `batchContext` on the connection (`c.batch` already exists and holds the segment size and ECN marking):
- the path ID and its `pathApplication`;
- the peer ID in use and the network tuple;
- the payload limit;
- the keys and their remaining packet budget;
- the ACK path.

**Each further packet calls a batch-only builder, `nextBatchedPacket`.** It keeps the per-packet work that can change between packets, as quic-go's loop does:
- the congestion and pacing check;
- the admission and capacity checks, before anything commits: amplification credit (`budget.CanSend`), the transport ledger's room (`reclaimSent`), and recovery's capacity (`CanTrack`/`CanRecord`, outstanding packets). Earlier packets in the batch use these up with no owner event in between (`path_send.go`), so they aren't batch-invariant;
- ECN marking (already a batch constraint);
- the packet-number skip (already ends a batch);
- queue selection and frame building;
- sealing;
- recording.

It skips the gates the context covers. Any of these ends the batch, so the next packet takes the full path:
- **Keys:** a key update, or the packet count reaching `updateKeysBeforeLimit`'s threshold: three-quarters of the keys' limit (`keyphase.go`), not the limit itself. At that threshold it starts a key update, and it can queue a rate-limited PING when an ACK is needed. The context holds the packets left before the threshold and counts down. A batch never crosses it, and every packet at or above it takes the full path, so the update and PING checks still run.
- **Frames:** any frame that isn't plain data. Path-affine frames (`0x1a`, `0x1b`, MTU probes, PATH_RESPONSE) already end a batch.
- **Connection IDs:** a packet carrying NEW_CONNECTION_ID or PATH_NEW_CONNECTION_ID. The router must hold the ID before the packet leaves, so that packet runs `Router.Sync` itself, as today.
- **Anything else that only a lone packet's path handles:** closing, draining, migration, a pending write, or loss of confirmation. These can't happen within a batch: the batch is built in one owner call, with no input or commands in between. The context asserts this in tests rather than checking per packet.

**Once per batch:** `Router.Sync`, the path timer's `arm` and `publishStatistics` run when the batch closes, against the state after its last packet. Every packet still has its own `recordSent`, so recovery is unchanged.

**Not deferred: `syncAt`'s NEW_TOKEN retry.** `ServerEndpoint.syncAt` does more than routing: it retries NEW_TOKEN issuance after an earlier `ErrSendBuffer` (`endpoint.go`). A packet mid-batch can free the queued bytes that let the retry succeed: sending DATAGRAM frames releases `queuedBytes`. The retry then queues a control frame that later packets in the batch would see. So while a token issuance is pending, each packet keeps its per-packet `syncAt`, as today. Only the routing part of the sync is deferred, and only when nothing is pending.

**Not skipped: migration cleanup with retirements pending.** `nextBoundProbe` calls `retireMigrationReservations` on every packet. Under queue pressure that's refused (`ErrSendBuffer`) and retried, and a packet mid-batch can free the room that lets the retry queue its RETIRE frames. So while any migration reservation is waiting to be retired, each packet keeps the full `nextBoundProbe` step. The skip applies only when none is pending, which is the steady state of a bulk transfer. The same holds for anything else that retries a control frame on `ErrSendBuffer`: it keeps its per-packet call while it has a retry pending, and the read-only check above panics if one is missed.

**Verification:**
- **A test-only mode checks decisions, not bytes.** Building a packet twice can't be compared reliably: building consumes randomness (packet-number skips, GREASE bits, PADDING) and changes send state (pacing, sealed counts, queues), so a second build differs from the first even when both are right. Instead, before each batched packet, the mode re-runs the skipped gates and lookups read-only against the current state. It asserts that they'd allow the packet and would choose the same path, peer ID, tuple, payload limit, keys and ACK path as the context. Any write that a gate would have made is caught, since the read-only check panics if a gate wants to act (queue a probe, retire a reservation, start a key update). This follows the `verifyResetSync`/`verifyPathZero` pattern and runs across the transport suite.
- **New batch-specific tests,** since nothing existing covers these boundaries in a batch. `TestBatchKeys` checks segment sizes, packet and byte limits and numbering, not keys. The key-update and PING tests (`key_update_ping_test.go`) send single packets. The new tests:
  - a batch that reaches the early key-update threshold, which must end there and start the update on the next packet;
  - a refused update at the threshold, which must still queue the rate-limited PING when an ACK is needed;
  - batches that run out of amplification credit, transport-ledger room and recovery capacity part way;
  - a batch while NEW_TOKEN issuance is pending, whose retry must land at the same packet as the full path's.

### Phase 2: record a batch at once

`recovery.OnSent` runs per packet (0.44 s, of which `congestionHistory.sent` is 0.13 s and map work 0.08 s). An `OnSentRun` taking a batch's packets, all consecutive in one space with one ECN marking, could:
- append them to the ledger and history as a run;
- add the run's ECN counts once: they're sums, so aggregating them is exact.

It can't share anything packet-specific. `deliveryRate.stamp` records each packet's own bytes in flight, which grow with every packet sent, and its own send time and delivery state. So `OnSentRun` still stamps each packet in order, as consecutive `OnSent` calls would. The test for it is a differential one: for random runs, it requires the same ledger, history, ECN state, bytes in flight and per-packet stamps as ordered `OnSent` calls.

It also can't defer anything a later packet's admission reads. The congestion and pacing checks for packet *n*+1 must see packet *n* already counted. So each packet's bytes in flight, its congestion-controller callback (`OnPacketSent`) and its pacer budget are still applied as it's sent, before the next packet is admitted. The ledger can't wait either: its count is admission (`CanTrack`, `CanRecord`), and both ACK-only eviction and ECN marking's capacity (`CanMarkECN`) read it. So every packet's ledger entry, eviction and ECN counts must also be in place before the next packet is admitted. That leaves `OnSentRun` almost nothing to batch: the history append and the call overhead. **Phase 2 is therefore unlikely to be worth building.** It stays here only as a question for the post-Phase-1 profile: if recording still ranks high, the answer is to make each `OnSent` cheaper, not to defer it. The differential test checks the admission decisions too: at each packet in a random run, `CanSend`, the pacing delay and bytes in flight must match what ordered `OnSent` calls give.

This only starts if Phase 1 lands and the profile still shows recording as a top item.

## Validation

Every phase is measured on the droplet: owner time from a labelled profile, then the scoreboard over five interleaved rounds. A phase that saves nothing measurable is dropped, however clean its profile looks, as the sent ring and the per-packet trims were (docs/SENDER_OWNER.md).

The loss matrix (`BenchmarkLossMatrix`) runs for Phase 2, since it changes recovery's bookkeeping.

## Expected

At most the ~1.1 s identified, about 13% of the owner. If the owner stays the bottleneck, that's up to about 15% more Bulk throughput on the droplet. Phase 0 says whether any of that is real before Phase 1 is written.
