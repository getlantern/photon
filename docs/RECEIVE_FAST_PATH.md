# A fast path for established flows on the receiving owner: design

Status: proposed 2026-12-18. **Stages 1 and 2 are implemented** (`internal/transport/receive_fast_path.go`); the connection-level lookup bypass is still proposed. **Stage 3 was built and measured, and not adopted** (2026-12-21, see "Stage 3" at the end). It follows the receive diets (#182, #183, #184) and [BULK_LINUX.md](BULK_LINUX.md).

## Stages

- **Stage 1, implemented: the routing bypass.**
  - A matching datagram skips foreign forwarding, raw capture, socket coverage and the router lookup.
  - It then goes to `receiveKnownDatagram`, the generic chain's known-connection branch, which both paths now call. So everything from the connection's receive onward is the same code: `receiveRoutedDatagram`, the endpoint's `syncAt` after every datagram (it is not gated in stage 1), the reset fallback and the progress test.
  - **What can take it:** a short-header datagram, with a non-zero routing CID length and address-aware routing (`e.networks`), and no foreign forwarding registered at all. The connection may be on the path engine or the base branch.
  - **Remembering the flow:** only when the generic chain routed the datagram to a connection that authenticated it, and its CID still routes there after the receive. Receiving can retire that very CID, for instance a retirement applied when a path activates.
  - **Measured:** Bulk +1.1%, 100 connections +1.0%, RPC latency −0.8%, handshake flat. That is less than the "Expected effect" below, because #184 had already made the routing lookups cheap.
- **Stage 2, implemented: the cached owner and the gated sync.** A flow with a network owner goes to `receiveFlow`, which calls the owner directly (it can't change under a live flow: `Remove` drops the flow, and `bindLearnedOwner` only fills a missing owner, which a flow without one leaves to `receiveKnownDatagram`). It runs `syncAt` only when `syncNeeded` says something could act. The conditions are: the connection failed, closed, closing or draining; its route out of sync with this router; forward registrations; the reset index's current key changed (and always, in tests, where the index re-verifies its cache); a server connection not yet announced; or an address token pending. Accounting and the reset fallback to other connections' tokens mirror `receiveKnownDatagram`. Measured: Bulk +2.0%, CPU −1.5% per byte; RPC, 100 connections and handshake flat.
- **Proposed:** skip the connection-level lookups (`lookupLocal`, the path lookup).
- **Stage 3, measured and not adopted:** items 1–3 were built (#200) and came out performance-neutral at their final head. Item 4 added nothing on top. #200 was closed; its fixes to problems that predated it, the closing-cache trim and the idle trim on every retirement, landed separately. See "Measured" under "Stage 3" below.

## Problem

Bulk on the Linux droplet runs at about 0.76× quic-go's throughput. **The receiving owner sets that rate.** A scratch probe added a fixed busy delay to each data packet on one side at a time. Five rounds, rotated:

| Extra delay per data packet | Bulk |
|---|---|
| receiver +200 ns (about 5% of its per-packet cost) | −5.6% |
| receiver +600 ns | −12.5% |
| sender +200 ns | −1.4% |
| sender +600 ns | −3.5% |

So every nanosecond removed from the receiving owner's per-packet work shows up in Bulk, roughly one for one, until the sender binds. Work moved elsewhere on the receive path doesn't help. Opening packets on the socket reader ([OPEN_ON_READER.md](OPEN_ON_READER.md)) gained nothing after #182.

**The routing layers.** Before a short-header datagram reaches its connection's packet handling, it passes through five layers. Each recomputes, per datagram, a routing decision that almost never changes within a flow. In a perf profile of main (232101b), these layers took about a quarter of the receive path. The rest is work that must happen: opening the packet (23%), parsing frames (9%) and dispatching them (28%).

| Layer | Own cost, % of receive path |
|---|---|
| `UDPServer.handleReceivedTouching` | 7.7 |
| `ServerEndpoint.handleNetworkDatagramECN`, including `Router.RouteNetwork` (4.4) | 5.5 |
| `ServerEndpoint.receiveRoutedDatagram`, including `syncAt` (2.2) | 3.5 |
| `networkOwner.receiveECN` | 1.3 |
| `Conn.handleBoundMultipathPacketECN`, including `publishStatistics` (2.5) | 6.3 |
| **total** | **24.3** |

#184 already cut the duplicate tuple and CID lookups inside these layers. What remains is the layering itself: each layer re-derives where the datagram goes, and how much work follows depends on it.

## Idea

Each owner remembers the **flow** of the last datagram that authenticated: the connection, path and addresses it went to, keyed by what identifies it on the wire. When the next datagram has the same key, and nothing the generic chain's routing depends on has changed, the owner hands it straight to the connection's per-packet handling. Everything the generic chain does per datagram and that isn't routing still runs, in the same order.

When anything doesn't match, the datagram takes the generic chain as now. So does any datagram that fails to authenticate on the fast path: the failure handling is exactly the generic chain's.

## Design

### The flow entry

One per owner (`UDPServer`), written only after a datagram routed by the generic chain authenticates. It holds:
- **the key:** the raw local and remote addresses, and the destination CID's bytes, as `routingDCID` slices them at the router's CID length. The key applies only to short-header datagrams.
- **the target:** the connection, its `networkOwner`, the path ID and `state.application`.
- **the versions it was valid under**, listed below.

A datagram that doesn't match the key costs one comparison: two `netip.AddrPort`s and up to 20 bytes.

**The entry holds nothing past its connection.** The owner's `onRemove` hook, which `ServerEndpoint.Remove` already calls for every removed connection, clears the whole entry when it targets that connection. So does the owner's teardown. Without that, an idle listener would keep a removed connection, its `networkOwner` and its application state reachable through the entry: the version and liveness checks only run when a datagram arrives. #184's CID cache follows the same rule, cleared in `Router.Remove`.

### What the generic chain checks, and how the fast path covers each

Each per-datagram check in the chain falls into one of three groups. A check either still runs, is proved unchanged by state recorded in the entry, or applies only to datagrams the fast path never takes.

**Still runs for every datagram, as now:**
- `settleWrites` before anything else. It can close or remove the connection, so the liveness checks below come after it.
- ECN codepoint validity, `recordReceivedDatagram`, the size check against `MaxUDPPayloadSize`, and `parseHeader`, whose QUIC-bit policy is per packet and whose header decoding needs.
- Opening the packet and everything after it in `handleBoundMultipathData`: the CID and tuple notes, `budget.Received`, dispatch and `armPathRecovery`.
- The `closeReceiveFailure` handling, `publishStatistics`, `e.authenticatedDatagrams` and the endpoint's sync (below), `touch(c)` and buffer release.

**Proved unchanged by state the entry records.** The fast path declines if any of these has changed since the entry was written:

| Generic check | State that must be unchanged |
|---|---|
| foreign forwarding (`forwardRoute`, forward registrations) | a new `foreignVersion` on the router, bumped wherever `foreignIDs` or `forwardRegistrations` change. It doesn't exist yet: `forwardDirty` flags only revocation. |
| raw non-QUIC capture (`captureNonQUIC`) | `s.nonQUIC` nil, or the packet's QUIC bit set (a per-packet byte test) |
| socket coverage (`coveredLocal`) and `e.closed` | `e.socketsVersion` and the two map sizes `coveredLocal` already memoises on; `e.closed` false |
| routing (`RouteNetwork`, `routeIdentity`) | `r.idsVersion` (#184), which changes with every write to the CID map. Zero-length CIDs route through peer buckets that it doesn't cover, so the fast path excludes them. The peer recorded for a non-multipath route is immutable after `Add`. |
| the connection's owner (`e.networks[c]`, `bindLearnedOwner`, `activate`) | the same `networkOwner` pointer, still in `e.networks`; `activationChecked` true; `c.multipath` non-nil and unchanged |
| connection liveness (`Closing`, `check`, `confirmed`) | `c.err` nil, not closed, `c.closing` nil, not draining, `confirmed` true. Checked for every datagram: a few field reads. |
| `lookupLocal` and the path lookup | `c.routeSync.matches(c)` (#182 already maintains it), plus the same `state.application` pointer |
| tuple versus path (`*state.application.network == tuple`) | the same pointer, compared by value for every datagram. Migration and path changes write it. |

**Only for datagrams the fast path never takes (stage 2; stage 1 bypasses only routing, so new paths, migration candidates and the base branch still reach their usual connection-level handling):** long headers and coalesced packets, unknown CIDs, the first datagram of a flow, forwarded datagrams, socket errors, ICMP, new paths being accepted, migration candidates and the base (non-multipath) receive branch.

### Authentication failure

The fast path processes each datagram once, and continues from its own attempt. It never restarts the generic chain for the same datagram: that would record its receive totals twice and count a failed open twice against the integrity limit (`failedAuth`), reaching the limit early.

What follows depends on whether the attempt authenticated, which is what the generic chain tests too (`authenticatedPackets` before and after):
- **Not authenticated** (a failed open, or a datagram dropped before opening): the fast path runs the generic chain's failure handling, from where that chain would reach it, in the same order:
  1. the connection's stateless-reset check (the deferred check in `handleBoundMultipathPacketECN`);
  2. `receiveResetFallback` over the other local connections;
  3. `foreignResetMatch`;
  4. `handOffShardReset`, which takes over the buffer.

  It also drops the entry.
- **Authenticated with an error** (a key-update or reserved-bit violation, which `packetOpenFailure` counts as authenticated, then fails the connection): no reset fallback. It goes through the `closeReceiveFailure` handling and the sync as the generic chain would, and in stage 2 the liveness check drops the entry on the next datagram. Stage 1 checks only that the connection isn't closed: a closing or draining connection still takes the routing bypass while it stays registered, and the shared receive handling deals with its state.

So the fast path shares the generic chain's handling below routing, rather than reimplementing it. In code, those steps become functions both paths call.

### The endpoint's sync after receive

`syncAt` runs after every datagram today. On the fast path it runs only when something it acts on may have changed, and those checks are cheap:
- **`router.Sync`:** `c.routeSync.matches(c)`. A RETIRE_CONNECTION_ID frame, or the connection issuing new IDs, changes the local IDs, and then the full sync runs. A received NEW_CONNECTION_ID changes the peer's IDs instead, which the reset index's key covers (next item), not the local route.
- **Removal and `onTerminal`:** `c.err`, `closed`, `Closing()` and `Draining()`, read after the packet.
- **The accept-queue announcement:** `announced[c]` already set, or `confirmed` unchanged.
- **The reset index:** the connection's current `resetKeyOf` equals `c.resetSynced`. That is the test `resetTokenIndex.sync` itself makes. It is computed now, not recorded: a NEW_CONNECTION_ID frame changes the peer's generation, and with it the key, without changing `resetSynced` or the local routing IDs. A connection whose key isn't cacheable takes the full sync.
- **The address token:** no issuance is pending. That holds for a client, without `AddressTokens`, or with `addressTokenIssued` set. A server still waiting to issue one to a validated client runs `syncAt` on every datagram as now: issuance can fail with `ErrSendBuffer` and is retried on later events, and an ACK that frees queue space changes nothing else the fast path watches.

If any of these changed, the full `syncAt` runs as now.

One behaviour to keep: `onTerminal` is called on every sync while `c.err` is set. The fast path never runs on such a connection, because liveness is checked first, so this doesn't change.

### Scope (stage 2)

Stage 1's eligibility is `fastFlow`'s, described under "Stages" above.

- **Covered:** connections on the path engine (`c.multipath` non-nil) with one path (`only()`). That is every default connection after confirmation, Bulk's receiver included.
- **Deferred:** several paths, and the base branch (`HandleDatagramECN`).
- **Sharded listeners and forwarding:** the fast path applies per owner, after the reader has already chosen the shard. Forwarded datagrams arrive on their own channel and take the generic chain.

## Expected effect

About half of the routing layers' 24% is work the fast path skips. The rest still runs: `settleWrites`, statistics, the sync's cheap checks and the progress test. So the receiving owner should lose about 10–14% of its per-packet work. At the measured sensitivity, that's about +7–10% on Bulk, unless the sender binds first: the probe showed it has some headroom.

RPC and the many-connection case should gain a little or stay flat. Their datagrams also repeat flows, but the routing layers are a smaller share of their cost.

## Validation

- **Equivalence tests:** for every row of the table above, change that state between two datagrams of one flow, and assert that the fast path declines and the generic chain's outcome follows. For example: retire the CID, abandon the path, migrate the tuple, close the connection, register a forward route, close a socket.
- **Mutation checks:** remove each guard in turn, and a test must fail.
- **Authentication failure:** a stateless reset, and a packet for another local connection's token, arriving on a cached flow still reset or are handed off as now.
- **Measurements:** an interleaved droplet A/B on Bulk, RPC, 100 connections and handshake. The delay probe re-run on top shows whether the receiver still sets the rate.

## Alternatives considered

- **Thread computed values down the existing layers.** #184 did this for the tuple and the CID; the layers' remaining cost is their own.
- **Open packets on the reader.** That moves work rather than removing it, and measured nothing after #182 ([OPEN_ON_READER.md](OPEN_ON_READER.md)).
- **Restructure the receive chain for all datagrams.** That's a large change across endpoint, router and connection ownership. The fast path gets most of the gain for the common case, and leaves the generic chain as the reference behaviour.

## Open questions

- Is one entry per owner enough? A listener's owner serves many flows. If interleaved flows make the entry miss too often, a small per-connection entry, found through the CID, could replace it. Measure it on the 100-connection case.
- Can `publishStatistics` (2.5% of the receive path) be made cheaper while keeping its promise of a snapshot per datagram? Stage 3 takes this route for the counters-only publish (a sequence counter around the two received counters); the full publish keeps its mutex.

## Stage 3: relieving both owners together

### Why the receiver-only model no longer holds

The "Problem" section's delay probe found the receiving owner setting Bulk's rate, with the sender far from binding. Since then the window (#196) and pacing (#198) on host paths, and the receive diets, have moved both owners to the edge. The same probe at `main` c3b1031, 9 interleaved rounds:

| Extra delay per data packet | Bulk, then (232101b) | Bulk, now (c3b1031) |
|---|---|---|
| receiver +200 ns | −5.6% | **−6.1%** |
| sender +200 ns | −1.4% | **−5.1%** |

Either owner now costs Bulk about as much per nanosecond as the other. Taking work off one alone shows nothing, because the other binds at once. Every one-sided relief measured 2026-12-20 was flat:

| Change (9 rounds against `main`) | Owner relieved | Bulk |
|---|---|---|
| Busy send-buffer cache sized to the window | sending | flat |
| Owner clock from one monotonic read | both, a little | −1.0% |
| Receive queue of 1,024 for dialed sockets | receiving reader | +0.8% |
| Settled receive skip (below), alone | receiving | +0.9% |
| Open on the reader ([OPEN_ON_READER.md](OPEN_ON_READER.md)), alone | receiving | −1.1% |

A scratch build with the first, second and fourth together gave **Bulk +3.1%** (medians 385.42 against 373.96 MB/s, higher in 8 of 9 rounds) and CPU per byte **−1.8%**, with 100 connections and RPC flat. That is the measured ceiling for stage 3.

At c3b1031 photon runs at 0.909× quic-go on Bulk (10 interleaved rounds), with the same total CPU per byte. In a scheduler trace of five Bulk runs, photon's receiving owner runs 0.731 s against quic-go's receiving loop at 0.613 s (+19%), and its sending owner 0.814 s against 0.746 s (+9%).

### What the scratch skip removed, and what it needn't

The scratch skip took six steps off every short-header datagram on a connection with one validated path and no migration. Four are cheap and keep migration and address validation correct, so stage 3 keeps them:
- `localIDs.noteReceived` returns after one comparison when the CID and tuple repeat (#195).
- `numberSpace.notePacketNonProbing` is one comparison for a STREAM-only packet. Migration needs its watermark (RFC 9000 §9.3).
- `settlePeerAddress` returns at once without a migration.
- `Amplification.Received` adds to a counter.

What a settled datagram really pays for is:
- **two defers** in `handleBoundMultipathPacketECN`. One publishes statistics. The other is a closure that tests for a stateless reset, which it needs only when the packet didn't authenticate.
- **the statistics mutex**: #194's counters-only publish still takes `statistics.mu` once per datagram to store two counters.

### Design

1. **A settled receive without defers.** For a short-header datagram on the connection's established tuple, `handleBoundMultipathPacketECN` runs what it runs today, in the same order, without deferring the two ends:
   - first, the ECN codepoint check, `recordReceivedDatagram`, and the empty and `MaxUDPPayloadSize` checks;
   - then `handleBoundMultipathData`;
   - then the stateless-reset test, under the same condition as the deferred one (no packet authenticated, the tuple known, not closed or draining). As now, its `beginDraining` result replaces the error returned;
   - last, the statistics publish, as the deferred calls run today (last in, first out).
   A panic in between already ends the process, so the defers' only role here was ordering. Any other datagram takes the current, deferred path.
2. **Received counters behind a sequence counter.** `BytesReceived` and `PacketsReceived` move out of the locked snapshot into a pair stored under a sequence counter, all three accessed atomically.
   - **Both publishes store the pair:** the counters-only publish stores only the pair, without `statistics.mu`; the full publish stores the rest under the lock as now, and the pair the same way. So the pair is never older than the last publish, whichever kind it was.
   - **The sequence brackets every publication, full ones included:** the owner, the only writer, makes the sequence odd, stores (the pair, or the locked fields and the pair), and makes it even again.
   - **`Statistics` retries the whole read:** it reads the sequence, copies the locked fields and the pair, and reads the sequence again, starting over while it is odd or has changed. A snapshot then never mixes fields from two publications, which `ConnectionStats` promises.
   - **A closed connection's snapshot stays fixed:** the pair is stored only where the publishes store today, and both skip a closed connection.
   - The counters can be a datagram newer than the rest of the snapshot, as they can be today between two publishes.
3. **The busy send-buffer cache sized to the bytes in flight.** A connection with data outstanding caches retired payload buffers up to the bytes it has in flight, between 512 KiB and 4 MiB, instead of a fixed 512 KiB. The count limit scales with it, a buffer per 2 KiB (it is 256 today, and alone would still spill). At #196's window gain, about 800 buffers are in flight in loopback Bulk, so most of an ACK burst's buffers spilled into the shared pool, costing a 2 KiB clear and a pool round trip each. That was about 300 ms of the sending owner in a 60-run profile.
   - **In flight, not queued:** an application can queue far more than its congestion window allows, for instance behind flow control. Bytes in flight are bounded by the window, so the growth above the floor follows the window.
   - **As they were before the ACK:** the buffers an ACK retires are its own bytes leaving flight. An ACK for a whole window would otherwise drop the bound to the floor while it retires every buffer, spilling the burst the cache exists for. So the bound uses the bytes in flight at the start of the ACK being processed, call it F. At that start, the cache is also trimmed to the new bound, clearing what it gives the shared pool, so buffers kept under an earlier, larger F last only until the next ACK (or the idle trim, as today).
   - **In total:** a busy connection keeps at most min(4 MiB, max(512 KiB, F)), with F its latest pre-ACK flight. N busy connections hold at most the sum of that: no more than N × 512 KiB (today's bound) plus the sum of their F, and N × 4 MiB at the very worst. A mix of small and large windows can exceed both N × 512 KiB and the sum of F alone.
   - **Worst case per connection:** 4 MiB, reached only with 4 MiB in flight, against 512 KiB today.
4. **The owner reads only the monotonic clock.** This item is separable: it is the only one that touches wall time, and alone it measured −1.0%. The implementation measures the first three with and without it, and drops it if it adds nothing. `time.Now` reads the wall clock and the monotonic clock: 59 ns on the droplet's kvm-clock. An anchor plus `time.Since(anchor)` reads only the monotonic one (42 ns) and returns the same `time.Time` type. The owner still reads it as often as it reads `time.Now` today. Its monotonic reading is exact, so durations, deadlines and RTTs are unchanged. The owner re-anchors to `time.Now` once the anchor is a monotonic second old, one wall read a second.
   - **Its wall reading lags after a suspend or step:** the monotonic clock doesn't count time suspended (Linux, macOS) and doesn't follow clock steps. Until the next re-anchor, at most a monotonic second later, the owner's wall reading is behind by the suspend or step; afterwards it's behind only by NTP slew over a second.
   - **So owner times are converted where they leave the owner:** a time that outlives the process or another process reads is converted at the boundary, both ways. The implementation audits every such boundary; two are known:
     - **Address and Retry tokens** carry `now.Unix()` and are checked by other processes and after restarts, so their issue and check (`internal/token`) read `time.Now` themselves.
     - **Careful Resume's saved state:** BBR records `cr.measured = b.now` (`internal/recovery/bbr.go`), which becomes `ResumeState.Saved` in the public `CongestionStateCache` (`congestion_state_cache.go`), which an application may serialize. `measured` refreshes on every sample that isn't app-limited, nearly every ACK in Bulk (`bbr.go`, `updateMaxBw`), so it can't take a wall read of its own. It keeps the owner's `now`, and `Saved` exports it unchanged.
       - **Its monotonic reading is the runtime's**, the one `time.Now` takes, so the in-memory cache's aging (`now().Sub(saved)`, `congestion_state_cache.go`) is monotonic, exactly as today: immune to clock steps, and, as today, blind to time suspended. Stage 3 doesn't change it.
       - **Its wall reading is what a serialized cache keeps** (serializing a `time.Time` drops the monotonic reading). The re-anchor keeps it current: only a measurement within a second after a suspend or step can be behind by it, and the next refresh after the re-anchor corrects it. A suspend after the measurement leaves it at the measurement's real time, so serialized state ages by the suspend.
       - **Imported state keeps its `Saved` as it came,** and exports that unchanged until a measurement replaces it, as `CongestionState.Saved` promises: converting through the owner's clock and back isn't an inverse while that clock's wall reading lags.

### Validation

- **Settled skip:** `verifySettledSkip` (#194) already runs the deferred path's publish and arm and compares. Extend it to the inline reset test and publish: a test asserts a stateless reset on the established tuple still drains, and an unauthenticated datagram still reaches the reset fallback.
- **Counters:** statistics equal a full publish's after every datagram in the existing statistics tests. A race test reads `Statistics` during Bulk.
- **Cache:** an ACK covering every packet in flight keeps all the buffers it retires, up to the bound before it, and the next ACK trims the cache to its own bound. With bytes in flight varied independently of bytes queued, the busy bound follows bytes in flight and stops at the ceiling, and a large queued backlog with little in flight keeps it at the floor (a test of each, with mutation checks).
- **Clock:** with an owner clock whose wall reading is set an hour behind, a token's timestamp matches `time.Now`, and a Careful Resume state round-trips through a serialized `CongestionStateCache` with its age intact. With a fake clock: in memory, a state ages by the monotonic clock as today, through a backward wall step too. Serialized, a suspend after a measurement ages it by the suspend, and a measurement more than a second after a suspend exports its real wall time. Imported state, with the owner's wall reading an hour behind and no new sample, exports its original `Saved`.
- **Snapshot:** a race test reads `Statistics` while the owner alternates full and counters-only publishes, and checks each snapshot equals one publication's.
- **Measurement:** the four together against `main`, 15 interleaved rounds on Bulk, 100 connections, RPC and handshake. Then the delay probe again, to see which owner binds next.

### Expected effect

The scratch ceiling, +3.1% on Bulk, is roughly what the four design items should give together. The scratch skipped more than the design does, but the four receive steps the design keeps cost one or two comparisons each.

### Measured (2026-12-21): not adopted

Items 1–3 were built in #200, including the review's fixes: every queue retirement trims to the idle bound when it empties the queue, and the cache is trimmed on close. Measured on a new c-4 droplet (the one the scratch ceiling ran on was gone), interleaved rounds against `main`:

| Build | Rounds | Bulk | CPU per byte | Others |
|---|---|---|---|---|
| Items 1–3, before review fixes (ff33a08) | 15 | +0.4% | −0.8% | RPC CPU −1.4%; 100 connections and handshake flat |
| Items 1–3 + item 4 (scratch clock) | 15 | +0.3% | −0.6% | |
| The scratch ceiling, re-run | 15 | +1.7% | −1.2% | |
| Items 1–3 at #200's final head (20e8801) | 9 | −0.1% | flat | 100 connections −0.9%; RPC flat |

- **Not adopted:** at its final head the change was performance-neutral, so its added machinery (a sequence counter around the statistics, a helper on every queue retirement) wasn't worth keeping. #200 was closed.
- **Item 4** added nothing on top of items 1–3.
- **The ceiling is +1.7% on this machine,** not the +3.1% measured on the previous one. So per-packet trimming on the receive path has at most 1–2% left in it, and the remaining gap to quic-go (Bulk ≈0.91×) needs a structural change, not more per-packet work.
- **One fix kept:** `startClosing` zeroed the queue without trimming the send-buffer cache, so a locally closed connection held its busy cache (up to 512 KiB) through its closing period. It now trims to the idle bound.
- **Fixed afterwards:** the idle trim ran only in `putSendBuffer`, so when the item that empties the queue has no buffer to put (an empty FIN, a control frame, a STREAMS_BLOCKED that MAX_STREAMS retires), an idle connection kept its busy cache, up to 512 KiB, until its next send or disposal. Every retirement now goes through `unqueue`, which trims when the queue empties, as #200 did.

### Open questions

- **The sending owner's ACK path** costs 1.68 s against quic-go's 0.95 s in the 60-run profile. After the cache, the per-packet layers (+0.21 s) and ACK frame parsing (+0.10 s) remain. A stage 4 could take them on, measured with the receive side relieved in the same build.
- **What binds after stage 3?** If the probe shows both owners still at the edge, the remaining gap is per-packet work on both, and further stages need paired changes again.

