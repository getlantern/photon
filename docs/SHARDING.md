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

The reader parses only the header's destination connection ID. Long headers carry its length. Short headers use the listener's fixed length (`router.cidLength`).

1. **Server-issued connection IDs encode their shard.** photon's default generator reserves the first byte for the shard index and keeps the remaining bytes random, so routing is stateless and needs no table. With the default 8-byte length, a CID has 56 random bits instead of 64, still well beyond what RFC 9000 §5.1 asks for unlinkability. Every server CID photon generates carries it: the first server SCID (`admission.go`), issued CIDs (`local_ids.go`) and preferred-address CIDs.
2. **Client-chosen connection IDs go by a keyed hash.** A client's first Initial, its 0-RTT and its pre-confirmation Handshake packets carry a destination CID the client chose. The reader maps it with a keyed hash (Go's `hash/maphash` with a per-listener random seed, so a client can't steer its connections onto one shard). Every packet with that DCID lands on the same shard, and that shard admits the connection.
   - The **Retry SCID**, today 8 random bytes in `admission.go`, is generated for the shard that sent the Retry. The client's next Initial then returns to that shard, which isn't required since tokens are stateless, but keeps a client's handshake on one owner.
   - The client's original DCID stays registered as an Initial routing alias, as today, inside the owning shard.
3. **A user-supplied `ConnectionIDGenerator` controls every bit,** so its CIDs can't encode a shard. Such listeners keep a shared CID→shard registry (a sharded concurrent map, written only when a shard issues or retires a CID, read per datagram). A listener whose generator can't be wrapped can also choose `Shards: 1`, today's behaviour.

A datagram whose CID routes to a shard that doesn't know the connection is treated as that shard's unknown CID. It goes to stateless reset, version negotiation or admission as today. Because every server CID encodes its shard, an unknown CID routed this way is unknown to every shard.

### What stays per shard

- the connections, their streams, recovery and congestion state;
- the Router's CID map, tuple map and reset-token index, for its own connections;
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

- **Default:** one reader goroutine per socket, as today. Its per-datagram work is a header parse and a channel send, so it isn't the bottleneck. Decryption happens on the shard.
- **Linux:** a reader can also batch with `recvmmsg` (see the batched-I/O work), handing each shard its datagrams in one channel operation.
- If one reader ever saturates, a later step adds readers on `SO_REUSEPORT` sockets. Those land packets by 4-tuple, so they would re-route by CID to the owning shard. The existing forward-route machinery does cross-owner hand-over already, though built for client migration.

### Dialed connections and Transports

- `DialAddr` gives each connection its own `UDPServer` and socket, so dialed connections already run on separate goroutines and need no sharding.
- A `Transport` shared by many dialed connections and a listener is a listener socket: it shards the same way, with dialed connections assigned to a shard by their own SCID.
- Cross-Transport migration (`AddMigrationPath`) forwards to a connection's owner, which becomes its shard. The forward machinery already addresses an owner, not a socket.

## Phases

| Phase | Delivers | Verified by |
|---|---|---|
| 1 | Shard-encoding CID generation, a keyed hash for client CIDs, and a pure routing function with tests | Unit and fuzz tests: every packet type routes to one stable shard; an unknown CID resolves to one shard |
| 2 | Listener-level accept queue, atomic connection count and reset limiter, `ServerEndpoint` able to run as one of N | Existing suites with `Shards: 1`, then `Shards: N` |
| 3 | N run loops behind one reader with concurrent writes, on by default for listeners | Full root and interop suites under `-race` at N = 1, 2 and 8; scoreboard ManyConns and Handshake rows |
| 4 | Custom-generator registry | Interop and migration suites with a custom `ConnectionIDGenerator` |

Success means the scoreboard's 100-connection row reaches quic-go's throughput or better, with no loss on the bulk, RPC and idle-connection rows.

## Open questions

1. **Default shard count.** Should it be `GOMAXPROCS` capped at 16, or fewer, such as half the cores, leaving room for the application?
2. **Shard bits.** One byte allows up to 256 shards and costs 8 bits of randomness per CID. Should the default CID length grow from 8 to 9 bytes to keep 64 random bits?
3. **Load balance.** Hashing assigns connections evenly by count, not by traffic. A few heavy connections can still land on one shard. Rebalancing would need moving a connection between owners, which this design avoids. Is that acceptable for a first version?
