# Sharded owners: design

Status: proposal, for review before code. Written 2026-11-28.

## Problem

One `UDPServer` owns a socket's endpoint, all of its connections and every write. Each socket has a reader goroutine (`readSocket`), but every reader feeds one run loop. That loop does each connection's AEAD sealing and opening, recovery, congestion control and `sendmsg`.

The design keeps photon cheap per connection. The scoreboard (`docs/benchmarks/SCOREBOARD.md`) measures 41% less heap and 31 times fewer goroutines per connection than quic-go. But a busy listener is capped at about one core. With 100 connections downloading at once, photon reaches 21 MB/s on about 1.4 cores while quic-go reaches 131 MB/s on about 3: the run loop spends most of its time in `sendmsg` and crypto for everyone.

The goal is to scale a listener's work across cores while keeping photon's per-connection costs: few goroutines, no lock on the hot path, all of a connection's state owned by one goroutine.

## Design

A listener socket gets **N shards** (default `GOMAXPROCS`, capped at 16, configurable). A shard is a run loop with its own `ServerEndpoint` holding a subset of the connections. Each connection belongs to exactly one shard for its lifetime, so everything inside `Conn` stays single-owner, as today.

```
            socket
              │  reader goroutine(s): parse header, pick shard, hand over the buffer
     ┌────────┼────────┬────────┐
  shard 0  shard 1  shard 2  ... shard N-1      each: run loop, endpoint subset,
     │        │        │                         timers, sealing, sendmsg
     └────────┴───┬────┴────────┘
                  │  concurrent writes to the one socket (safe for UDP)
            shared listener state: accept queue, connection count,
            reset rate limit, CID registry (only for custom generators)
```

### Routing a datagram to its shard

The reader routes each datagram in this order:

1. **Foreign migration routes.** The reader checks the listener's forward routes first (`Router.forwardRoute`). Those are CIDs of client connections owned elsewhere that use this socket as a migration path, with their own lengths (1–20 bytes). They go to their owner exactly as today. The forward-route table is listener-wide, published by owners as it is now, and read by the reader.
2. **One rule for every CID: `shard = maphash(dcid) mod N`.** The reader parses the destination connection ID: long headers carry its length, short headers use the listener's fixed length (`router.cidLength`). It hashes the ID with `hash/maphash` under a per-listener random seed, so a client can't steer its connections onto one shard. `maphash` isn't a cryptographic PRF, but a client never sees its output, so it can't steer *blindly*. A client can still steer adaptively. Every ID the server issues to it hashes to that connection's shard, so it can retire those IDs and reuse them as the DCIDs of new connections, landing them on the same shard. That only lets a client concentrate its own connections: it moves no other client's. photon itself has no per-source admission limit. `ServerEndpoint` bounds only the total connection count and leaves admission-rate limits to the deployment. So today a client's concentration is bounded only by `MaxConnections` and whatever per-source limits the deployment applies. This design doesn't add more. A built-in per-source admission limit would bound it, and would also help against connection floods in general; it's listed under open questions. There is no classification step, because client-chosen and server-issued IDs route the same way:
   - **A client's first Initial and its 0-RTT** carry a destination ID the client chose. It hashes to some shard, which admits the connection. The client's original DCID stays registered as an Initial routing alias inside that shard, as today.
   - **Every ID the server issues is generated to hash to its own shard.** That covers the first server SCID (`admission.go`), issued IDs (`local_ids.go`), preferred-address IDs and the Retry SCID. The generator draws random IDs until one lands on the shard, about N draws on average, at most a few microseconds per ID. No bits are reserved, so an ID stays fully random at any length: Transport's 4-byte default keeps 32 random bits, as now.
   - Once the client has the server's Initial it uses the server's SCID (RFC 9000 §7.2). So its Handshake packets, later 0-RTT and 1-RTT packets hash to the owning shard too.
3. **A user-supplied `ConnectionIDGenerator`** is drawn from the same way, calling it until an ID hashes to the shard. Draws that miss are discarded, about N−1 per issued ID. A generator that keeps state per ID, such as a counter, a fixed pool or an external routing table (QUIC-LB style), should opt into the registry below instead, and `ConnectionIDGenerator`'s doc will say that returned IDs may be discarded. A generator whose IDs can't vary enough to reach every shard fails over after a bounded number of draws to a shared ID→shard registry. That's a sharded concurrent map, written when a shard issues or retires an ID and read only for IDs that miss their hashed shard. Hash-routed IDs can't collide across shards, because an ID hashes to one shard only and only that shard issues or aliases it. Registry IDs break that, so the registry reserves listener-wide:
- Before advertising a registry ID, a shard reserves it atomically. The reservation fails if the ID is already a registry ID, a live ID or Initial alias of its hashed shard, or a prefix conflict with a foreign route.
- Reservations are released only by their owner, and are kept while a connection drains, as local IDs are today.
4. **Zero-length CIDs** can't be routed by ID: today's router tells such connections apart by peer tuple. A listener or Transport whose CID length is zero automatically runs one shard.

A datagram whose ID isn't known to its hashed shard is unknown to every shard, except for registry IDs, which the reader checks first. It then goes through the same unknown-datagram path as today, with one listener-wide step, stateless resets, described next.

### Incoming stateless resets

A stateless reset from a peer carries a random DCID, so its hash says nothing about which shard owns the connection. Today `Router.routeDatagram` falls back to a reset-token lookup across the endpoint's connections, with tuple checks and ambiguity handling (`router_reset_ambiguity_test.go`). Sharded, that index becomes listener-wide:
- A concurrent map from each peer-issued reset token to the shard and connection holding it, written by shards as tokens arrive and retire.
- The index is consulted in both cases today's endpoint uses its own: a datagram unknown to its hashed shard, and a datagram whose ID the shard knows but which fails authentication there. A reset's random DCID can match a live connection's ID, which `TestEndpointResetCIDCollision` covers within one endpoint. In both cases authentication on the routed connection takes precedence, as now. Exactly one eligible match elsewhere hands the datagram to that shard, which applies today's tuple check. Matches on several connections apply today's ambiguity rule across all of them, whichever shards they're on.
- The existing reset-return mailbox (`reset_return.go`), which lets two owners resolve a reset without waiting on each other, carries the hand-off.

### What stays per shard

- the connections, their streams, recovery and congestion state;
- the Router's CID map and tuple map for its own connections (reset tokens are also published to the listener-wide index above);
- timers, pacing and the send pass;
- the `WaitConn`/`DoConn` wakeups (the targeted-wakeup change keys waits to their connection), so a shard wakes only its own waiters.

Each shard writes its own datagrams with `WriteMsgUDP` on the shared socket. Concurrent writes on a UDP socket are safe in the kernel and in Go's `net` package. ECN is set per datagram through control messages already (`udp_ecn_send_unix.go`), and `HandleWriteError` and MTU handling stay synchronous on the shard that wrote.

### What is shared

| State | Today | Sharded |
|---|---|---|
| Accept queue (`ready`, listener generation, `listenerClosed`) | in `ServerEndpoint` | one listener-level queue that shards push admitted connections onto. `Accept` waits on it, and the listener generation becomes an atomic |
| `MaxConnections` (`router.capacity` against `len(e.conns)`) | per endpoint | an atomic count that shards reserve against before admitting |
| Stateless-reset rate limit (100/s, `endpoint_reset.go`) | per endpoint | an atomic token bucket |
| Retry and address-token keys, `ResetKey`, version policy | immutable | shared read-only, as now |
| CID→shard registry | none | only for custom generators (above) |
| Statistics | per connection | per connection, unchanged |

`CloseListener`, which iterates every connection, becomes a command broadcast to all shards.

### Readers

- **Default:** one reader goroutine per socket, as today. Its per-datagram work is a header parse, a forward-route check, a hash and a channel send, so it isn't the bottleneck. Decryption happens on the shard.
- **Linux:** a reader can also batch with `recvmmsg` (see the batched-I/O work), handing each shard its datagrams in one channel operation.
- If one reader ever saturates, a later step adds readers on `SO_REUSEPORT` sockets. Those land packets by 4-tuple, so they would re-route by CID to the owning shard. The existing forward-route machinery does cross-owner hand-over already, though built for client migration.

### Dialed connections and Transports

- `DialAddr` gives each connection its own `UDPServer` and socket, so dialed connections already run on separate goroutines and need no sharding.
- A `Transport` shared by many dialed connections and a listener is a listener socket: it shards the same way, with dialed connections assigned to a shard by their own SCID.
- Cross-Transport migration (`AddMigrationPath`) forwards to a connection's owner, which becomes its shard. The forward machinery already addresses an owner, not a socket.

## Phases

| Phase | Delivers | Verified by |
|---|---|---|
| 1 | Keyed-hash routing, shard-targeted CID generation (photon's and wrapped custom generators), the zero-length single-shard rule, and a pure routing function | Unit and fuzz tests: every packet type of a connection routes to one stable shard, any version's long header routes (Version Negotiation included), zero-length forces one shard |
| 2 | Listener-level accept queue, atomic connection count and reset limiter, `ServerEndpoint` able to run as one of N | Existing suites with `Shards: 1`, then `Shards: N` |
| 3 | N run loops behind one reader with concurrent writes, the forward-route check before shard dispatch, and the listener-wide reset-token index; on by default for listeners using photon's generator, while custom generators stay at one shard | Full root and interop suites under `-race` at N = 1, 2 and 8; migration tests showing foreign routes win; the reset-collision and ambiguity tests across shards; scoreboard ManyConns and Handshake rows |
| 4 | Custom-generator fallback registry with listener-wide reservations, which lets custom generators shard | Interop and migration suites with a custom `ConnectionIDGenerator`; collision tests between registry IDs, hashed IDs, Initial aliases and foreign routes |

Success means the scoreboard's 100-connection row reaches quic-go's throughput or better, with no loss on the bulk, RPC and idle-connection rows.

### Status

Phases 1 to 3 are implemented. Each step is listed below with its pull request. The plan above changed in these ways:

| Step | Pull request | What landed |
|---|---|---|
| 1 | #52 | `shardRouter`: keyed-hash routing of every datagram by destination ID, and `generateShardCID` |
| 2a | #58 | `listenerLimits`: route capacity and the reset rate, shared across shards |
| 2b | #59 | `acceptQueue`: one readiness order across shards, with each claim validated on the connection's owner |
| 3a | #60 | `NewShardedUDPServer`: N owners behind one reader, every shard built from one `Config`, and Accept handing back each connection's owner |
| 3b | #61 | `shardResetIndex`: a peer's stateless reset reaches the owning shard, and an ambiguous token resets nothing, wherever it lands |
| 3a follow-up | #63 | Deeper receive queues for sharded shards: 256 slots against 64 |
| 3c | this change | `Config.ListenerShards`: automatic by default, giving one shard per available CPU, up to 16 |

Where the implementation differs from the plan:

- **Which listeners shard:** only those from `ListenAddr` and `ListenAddrEarly`, and only with one socket, no preferred addresses and no multipath. Listeners from `Listen` and `Transport.Listen` run one owner. With multipath off for every sharded listener, the forward-route check before shard dispatch isn't needed yet; it comes with multipath support.
- **Custom connection-ID generators** stay at one shard until phase 4.
- **The reader still waits** whenever a full shard queue blocks it, rather than dropping the datagram. Measured at 8 shards, dropping did no better.
- **Tests:** with sharding on by default, every suite runs sharded on any multi-core runner, at the runner's core count. `PHOTON_LISTEN_SHARDS` runs a suite at a chosen count. #62 adds a CI job at 4 shards, and makes the variable reach every test binary that imports photon, http3's included.
- **Cost per listener:** one owner goroutine per shard, each with a 256-slot receive queue and a 64-slot reset-handoff queue. That is about 45 KB per shard, or 0.7 MB at 16 shards. Under a burst, the queued 2 KiB read buffers can reach 8 MB at 16 shards, against 128 KB for one owner. Issuing a connection ID takes about one random draw per shard.

## Open questions

1. **Generation cost.** Drawing until an ID hashes to its shard costs about N random draws per issued ID. That's negligible at photon's issue rates, but worth measuring under connection churn.
2. **Per-source admission limit.** Should photon gain a built-in per-source admission rate or count limit, independent of sharding? It would bound adaptive steering and connection floods without relying on the deployment.
3. **Load balance.** Hashing assigns connections evenly by count, not by traffic. A few heavy connections can still land on one shard. Rebalancing would need moving a connection between owners, which this design avoids. Is that acceptable for a first version?
