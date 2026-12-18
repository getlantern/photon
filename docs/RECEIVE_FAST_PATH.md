# A fast path for established flows on the receiving owner: design

Status: proposed 2026-12-18. **Stages 1 and 2 are implemented** (`internal/transport/receive_fast_path.go`); the connection-level lookup bypass is still proposed. It follows the receive diets (#182, #183, #184) and [BULK_LINUX.md](BULK_LINUX.md).

## Stages

- **Stage 1, implemented: the routing bypass.**
  - A matching datagram skips foreign forwarding, raw capture, socket coverage and the router lookup.
  - It then goes to `receiveKnownDatagram`, the generic chain's known-connection branch, which both paths now call. So everything from the connection's receive onward is the same code: `receiveRoutedDatagram`, the endpoint's `syncAt` after every datagram (it is not gated in stage 1), the reset fallback and the progress test.
  - **What can take it:** a short-header datagram, with a non-zero routing CID length and address-aware routing (`e.networks`), and no foreign forwarding registered at all. The connection may be on the path engine or the base branch.
  - **Remembering the flow:** only when the generic chain routed the datagram to a connection that authenticated it, and its CID still routes there after the receive. Receiving can retire that very CID, for instance a retirement applied when a path activates.
  - **Measured:** Bulk +1.1%, 100 connections +1.0%, RPC latency −0.8%, handshake flat. That is less than the "Expected effect" below, because #184 had already made the routing lookups cheap.
- **Stage 2, implemented: the cached owner and the gated sync.** A flow with a network owner goes to `receiveFlow`, which calls the owner directly (it can't change under a live flow: `Remove` drops the flow, and `bindLearnedOwner` only fills a missing owner, which a flow without one leaves to `receiveKnownDatagram`). It runs `syncAt` only when `syncNeeded` says something could act. The conditions are: the connection failed, closed, closing or draining; its route out of sync with this router; forward registrations; the reset index's current key changed (and always, in tests, where the index re-verifies its cache); a server connection not yet announced; or an address token pending. Accounting and the reset fallback to other connections' tokens mirror `receiveKnownDatagram`. Measured: Bulk +2.0%, CPU −1.5% per byte; RPC, 100 connections and handshake flat.
- **Proposed:** skip the connection-level lookups (`lookupLocal`, the path lookup).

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
- **The address token:** no issuance is pending. That holds for a client, without `AddressTokens`, or with `addressTokenIssued` set. A confirmed server still waiting to issue one runs `syncAt` on every datagram as now: issuance can fail with `ErrSendBuffer` and is retried on later events, and an ACK that frees queue space changes nothing else the fast path watches.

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
- Can `publishStatistics` (2.5% of the receive path) be made cheaper while keeping its promise of a snapshot per datagram? A sequence counter written around the fields, instead of a mutex, is the obvious option.
