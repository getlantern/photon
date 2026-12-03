# Pipelined sends: design

Status: phases 1 and 2 built; see "As built" and its results. Written 2026-12-01.

## Problem

After batched I/O on Linux (docs/LINUX_IO.md: #88, #90, #93, #94) and two rounds of engine work (#91, #92), the Linux scoreboard on a c-4 droplet (4 dedicated vCPUs) reads:

| Row | photon | quic-go |
|---|---|---|
| Bulk | 132–141 MB/s, 16.9 cpu-ns/B | 415 MB/s, 7.9 cpu-ns/B |
| 100 connections | 168–181 MB/s, 20.5 cpu-ns/B | 308 MB/s, 10.2 cpu-ns/B |
| RPC | 160 µs | 106 µs |

Multiply CPU per byte by throughput, and Bulk keeps about **2.4 of the 4 cores** busy in photon and about **3.3** in quic-go. The 3× gap in throughput is about 2.1× from CPU per byte and about 1.4× from parallelism. This doc is about the parallelism.

**photon puts the whole send path on one goroutine.** A socket's owner (`UDPServer.run`) does all of these in turn:
- builds each packet;
- seals it;
- writes it with `sendmsg` (`sendBatch` → `writeBatch` → `writeGSO`);
- handles its errors;
- processes the ACKs that come back.

In a Bulk profile, the two owners (client and server) account for 8.6 of 11.9 CPU-seconds, and the sender's is close to a full core. System calls are 24% of photon's CPU, and the sending owner waits out every one of them before it builds the next batch.

**quic-go overlaps them.** Its connection loop builds and seals packets and hands them to a per-connection send queue (`send_queue.go` in the pinned v0.65.0: a channel of 8 entries). A goroutine of its own writes them (`sendQueue.Run`). When the queue is full, the loop waits on `Available()`, and the kernel's work overlaps the next batch's construction. Its listener goroutine already does the receiving, as photon's readers do.

## Design

### A writer goroutine per owner

Each `UDPServer` gets a **writer** for each of its sockets. It writes queued entries in order and reports each result back to the owner. It holds:
- a FIFO queue of entries, 8 deep as quic-go's;
- a completion list;
- an `available` signal.

An entry is a GSO batch: the pooled batch buffer, its segment size, its peer and its ECN marking. It also carries an identifier the owner uses to find the batch's packets (below).

**Lifecycle.** An enqueue starts the writer if none is running, and the writer exits after a short idle time. So an idle dialed connection doesn't hold a goroutine and its stack. Each dialed connection has its own `UDPServer`, so this matters for idle memory (86 KiB a connection now).

The exit and the enqueue are decided under one lock, which guards the queue and a `running` flag:
- The writer exits only if, holding the lock, it finds the queue empty, and it clears `running` before releasing it.
- An enqueue, holding the lock, starts a writer if `running` is clear.

So no entry is ever queued without a writer to drain it.

**Sharded listeners.** `NewShardedUDPServer` runs several owners on one socket (`shard_server.go`). Each owner gets its own writer for that socket. The ordering guarantee below is per owner, which is what QUIC needs: a connection belongs to one owner, so its packets still leave in order, while different connections' packets interleave as they do today. The kernel takes concurrent `sendmsg` calls on one socket, as the shards already make them now. Each owner stops its own writer, and the socket closes after the last.

### When to offload

Offloading adds a goroutine handoff: wakeups, and a little latency. That's worth paying only when the owner has more to do meanwhile. So the owner keeps writing inline, as today, unless both of these hold:
- **The connection still has data queued after the batch** (`Conn.moreToSend`, already used to decide whether to extend a batch). A lone RPC packet then never goes through the writer.
- **The writer's queue has room.** When it's full, the owner stops building for this pass and waits on `available`, as quic-go's loop does. It never blocks there: commands, receives and timers carry on.

**Ordering.** Once an entry is queued, every later write by that owner on that socket goes through the queue too, inline-eligible ones included, until the queue drains.

An entry counts as queued until its `sendmsg` returns, even after the writer has taken it from the FIFO. The owner tracks entries outstanding, not just queued, so an inline write can't reach the kernel ahead of one still being written.

So an owner's datagrams leave in the order it built them. That covers single packets, close packets and probes, so that a CONNECTION_CLOSE doesn't overtake data the writer still holds.

### Probes stay synchronous

Two kinds of packet keep today's synchronous error handling:
- **MTU probes** are larger than the path's limit on purpose. Their `EMSGSIZE` narrows discovery's search (`RejectMTUProbe`), and that operation requires the probe to be the space's newest packet.
- **Path-validation and migration probes** have rejections of their own (`RejectMigrationProbe`).

So the owner builds such a probe only when its writer has nothing outstanding on that socket. It then writes the probe inline and handles the result there, as now.

**A drain barrier.** Waiting for an empty queue isn't enough on its own: other connections on the same owner could keep refilling it as it drains, and a probe could wait until validation timed out. So when any connection on the owner has a synchronous probe due on a socket:
1. The owner raises a barrier on that socket and stops queueing new entries there.
2. Writes for other connections wait behind the barrier; inline writes have to anyway, to keep the order.
3. Once the queue drains, the probe goes out inline.
4. The barrier drops and offloading resumes.

A due probe therefore waits at most the 8 entries queued when it fell due. Neither kind is urgent:
- discovery spaces its probes at least a second apart;
- validation's timers run in round trips.

A probe is therefore never queued, so the stale-failure rule below never sees one.

### Errors arrive late

Today a write is synchronous, so a rejected batch is still the newest packets of its space, and phase B1's exact rollbacks apply (`recovery.Sent.RejectBatch`, `RejectBatchECN`). With the writer, the owner may have built more packets by the time a result comes back. Those rollbacks then refuse, by design: they only roll back the newest packets.

The owner therefore remembers each queued batch until its result arrives:
- its packets (`batchPacket` descriptors, as `rejectBatch` uses now);
- its connection;
- the recovery instance it was built against, which belongs to one path and one network generation.

Each batch also records the path's **network generation**, a counter that every migration commit or recovery reset increments. The counter is needed because a recovery instance's identity alone isn't enough: `resetMigrationRecovery` resets a path's recovery in place, keeping its packet numbers and cumulative ECN evidence.

**Migration waits for its connection's writes.** While a connection has a migration in progress, from its first probe to its commit or cancellation, its writes are inline only, and the commit waits until the connection's outstanding entries have completed and been settled. So in the ordinary course, no completion crosses a migration.

The generation is the backstop. A completion is handled in one of three ways:
- **Its connection is gone, or the path was replaced:** it's discarded.
  - If the path was abandoned, `Abandon` has already taken its packets back.
  - If a migration replaced the path's recovery object, the old one's accounting is gone.
- **Same recovery instance, older generation:** the per-packet accounting is still settled, since the packets are still in that recovery. So an `EMSGSIZE` still cancels the range, and an ECN rejection still withdraws the markings. The path-level effects aren't applied: no MTU fallback, and ECN isn't failed on the new network, where neither result says anything.
- **Same instance, current generation:** handled in full, as follows.

Each kind of result is handled like this:
- **Success:** release the buffer and the descriptors.
- **`EIO`, a device that can't segment:** the writer handles it alone, as `writeBatch` does now. It turns GSO off for the socket and writes the segments one at a time. The owner's view of the flag becomes atomic. If a single write fails partway through, the connection is removed, as today.
- **A rejected ECN marking (`EINVAL` on a marked batch):** the writer posts the completion, and only then resends the batch unmarked. The owner withdraws the marking from those packets, and fails ECN on the path, with a new recovery operation that doesn't require them to be the newest (phase 1). For an older generation, the path's ECN state is left alone, so phase 2 needs the withdrawal without its path effect.
- **`EMSGSIZE`, a path smaller than the batch's segment:** the packets never left.
  - **The packets:** they're **declared lost now**, by a new recovery operation for a range anywhere in the ledger (phase 1), which re-queues their frames through the ordinary loss path. Like a lost MTU probe, this loss doesn't count as congestion. The numbers also join the rejected set, so an ACK naming them fails (`rejectedNumbers` gains out-of-order insertion).
  - **The path:** it falls back to the minimum size and validates it, as the synchronous rollback does.
  - **Stale failures:** several batches of the old size can already be queued when the first failure comes back, and they fail in turn. A failure whose segment is larger than the path's current limit is such a stale one: its packets are cancelled, but the fallback isn't repeated and validation isn't restarted. Only a failure at or below the minimum size means the path can't carry the minimum, and that removes the connection, as today.
  - **quic-go** simply carries on after `EMSGSIZE`, leaving the packets to loss detection. This is that, without waiting for the timer and without a spurious congestion response.
- **Any other error:** the connection is removed, as today.

Where the write is still inline, the synchronous rollbacks stay as they are. The new operations apply only to completions of queued entries.

**Completions come before the datagrams that depend on them.** An ACK must not be processed before the completion it depends on. Two cases matter:
- **ECN:** an ACK of an unmarked retry would consume the evidence the withdrawal needs.
- **`EMSGSIZE`:** an ACK of a later batch could make loss detection declare the unsent range lost, as congestion.

Three rules ensure the completion always comes first:
1. The writer posts a batch's completion before it writes anything after it: the unmarked retry, or the next entry.
2. A datagram that could acknowledge those packets left the host after that, so the reader receives it after the completion was posted.
3. The owner settles posted completions before it handles each received datagram, and before it runs timers. Checking for them costs one non-blocking test of the completion list.

Because the packets never left, no ACK can cover them first. And time-threshold loss needs at least 9/8 of an RTT, while a completion takes microseconds.

As a backstop, the phase 1 operations tolerate a range part of which has left the ledger anyway:
- **Cancelling** records every number of the range as rejected, and cancels what is still tracked.
- **ECN withdrawal** fails ECN on the path even when evidence is missing.

### Shutdown and removal

- **An orderly close** (`UDPServer.Close`, a listener closing, the last connection of a dialed socket ending) **flushes the queue first**. The owner stops queueing, and the writer writes what is already queued, so CONNECTION_CLOSE packets and the data before them still leave. quic-go's `sendQueue.Close` does the same. The flush is bounded: at most 8 entries, under a write deadline of about 100 ms. Then the owner lets go of the socket (below). A peer otherwise left with only its idle timeout learns the connection ended.
- **An abrupt stop** (a socket failure, or the deadline passing) lets go of the socket at once, which interrupts a write in progress. The owner then releases every entry still queued, buffer and descriptors.

**Letting go of a socket** follows the contract `closeSockets` keeps now:
- **An owned socket** is closed.
- **A borrowed socket** (`NewPacketServerBorrowed`, which public `Transport` uses) belongs to the caller, and `Transport.Close` promises to leave it open with its deadlines cleared. Such a socket can be a `*net.UDPConn` and so eligible for GSO, but it's never closed:
  1. A deadline in the past interrupts the writer's `sendmsg` and the readers' reads.
  2. The owner waits for the writer and the readers to exit.
  3. It clears the deadlines, including the flush's write deadline, before handing the socket back.
- **A connection removed while it has entries queued:** they're still written (they're valid packets), and their results are discarded.
- **`UDPServer.Close`:** waits for the writer, as it waits for readers today, after the flush, and for a borrowed socket, clears its deadlines once both have exited.

### Scope

Linux GSO batches come first, since that's where the measured gap is. Two extensions are left for after measurement:
- single-packet writes on other platforms, macOS among them;
- receive-side work such as decryption, if the receiver's owner turns out to be the next bottleneck.

## As built (phase 2)

The writer is `internal/transport/send_writer.go`, and the owner's side is `send_pipeline.go`. The build differs from the design above in four ways.

- **Ordering is per connection, not per owner.** QUIC needs a connection's packets in order, not an owner's. So each connection counts its own entries queued or being written (`Conn.queuedWrites`), and while that count is nonzero its packets on that socket go through the queue. Other connections keep writing inline. An RPC connection on a busy server socket then doesn't wait behind another connection's bulk transfer. The drain barrier and backpressure follow suit:
  - **Probes:** a connection with writes queued doesn't build a probe, and holding the probe holds its other packets too, so its queue drains.
  - **A full queue:** a connection whose next packet would have to queue on a full writer is passed over by the scheduler.
- **A migration commit doesn't wait for the connection's writes.** New batches already stop when a migration begins, since a migrating path doesn't batch. A completion that crosses the commit is caught by its generation: the path's network pointer, which a commit replaces. It settles its packets, and leaves the new network's MTU and ECN state alone.
- **Successful completions don't wake the owner.** A success only lowers a count, so it waits for the owner's next wake. The owner is woken only for an error, a full queue with room again, or a connection's last outstanding entry, which a held probe waits for.
- **GSO batches, and ACK-only packets, are offloaded, on Linux.** Any other single packet goes through the writer only to keep its order behind its connection's queued writes. ACK-only packets were added later (`queueACK`): a bulk receiver's owner, the busiest goroutine in Bulk once the sender had its writer, spent about a tenth of its time writing them.

### Results (2026-12-03)

The first three tries showed no gain. All three ran before #113, when the kernel dropped 0.7% of Bulk's datagrams for want of a receive buffer, and before #112 removed a queue rescan the writer made worse. Since then, traces show the sending owner 98–100% busy during Bulk once its syscall time is counted, a quarter of it in `sendmsg` (docs/HANDOFFS.md, "Results and findings").

DigitalOcean c-4 droplet, five interleaved rounds of the scoreboard; medians, ratios to quic-go on the same droplet:

| | `main` | the writer |
|---|---|---|
| Bulk | 230 MB/s (0.56×) | **248 MB/s (0.60×), +7.6%** |
| Bulk, CPU per byte | 10.40 ns | 10.62 ns, +2% |
| 100 connections | 269 MB/s | **285 MB/s, +5.8%** |
| 100 connections, CPU per byte | 13.41 ns | 13.49 ns |

**RPC** never reaches the writer: its 1 KB messages are single packets. Twelve interleaved rounds put it 0.9% slower (145.4 µs against 144.1, median), and 0.8% more CPU per RPC. It was slower in 10 of the 12 pairs. The new per-packet checks are a few branches, so part of that may be code layout.

**The owner is no longer saturated.** In a 4-P trace the sending owner falls from 98% busy to 84%, and the writer runs 26%. Throughput doesn't rise in proportion: the limit moves to BBR's window over a round trip one hand-off longer, and with a larger window (NewReno) to the receive side, whose owner blocks on its streams' mutex against the application's reads. That's the next limit.

The success line in the table below (more than 3 cores busy, Bulk +25%) isn't met. The writer stays for the gain it does give.

## Phases

| Phase | Delivers | Verified by |
|---|---|---|
| 1 | Recovery operations for packets that aren't the newest: declare a range lost without counting it as congestion; withdraw a range's ECN marking; out-of-order insertion into `rejectedNumbers`. The backstop for ranges partly out of the ledger. | Recovery unit and model tests: ranges below newer packets; accounting (bytes in flight, ECN counters, history) equal to an independent model; ACKs naming the range fail; a range partly retired. |
| 2 | The writer: queue, completions, `available`, the offload rule, FIFO ordering with in-flight writes, lifecycle, async error handling, shutdown, sharded owners. | Transport tests with a fake writer that completes later and out of step with the owner. Each error kind with packets built after the batch. An ACK arriving right after a failed batch's completion. Stale `EMSGSIZE` failures after a fallback. An MTU probe falling due with entries outstanding, deferred and then written inline. A validation probe that still goes out while another connection on the owner keeps producing batches (the drain barrier). A completion arriving after the path's recovery was replaced or its connection removed. A delayed failure across an in-place migration reset: its packets settled, the new network's MTU and ECN untouched. A migration commit waiting for its connection's outstanding writes. Ordering of inline writes against queued and in-flight ones. Backpressure. An orderly close with entries queued, a CONNECTION_CLOSE among them, which all reach the socket before it closes. An abrupt stop with entries queued, which releases their buffers. A borrowed socket (a `Transport`'s) closed with a write in progress and entries queued: the socket stays open, the writer and readers exit, and both deadlines are cleared afterwards. A connection removed with entries queued. An enqueue racing the idle exit, and a send after an idle exit. Two sharded owners on one socket. Suites on macOS and Linux, with `-race`. |
| 3 | Measurement | Droplet scoreboard. Success: Bulk keeps more than 3 cores busy and gains at least 25%; the 100-connection row gains; RPC no worse. |

## Alternatives considered

- **A writer per connection, as quic-go has.** photon's owner serves every connection of a socket, so a writer per socket matches its structure, and it keeps one FIFO per socket.
- **`sendmmsg` across connections** (LINUX_IO.md's "later"). That's fewer system calls, but no overlap: the owner would still wait out each one.
- **An owner goroutine per connection.** That's a much larger change to routing, sharding and command handling, for parallelism a writer gets most of.
- **io_uring.** Out of scope: a cgo-free Go integration and its kernel requirements are a project of their own.

## Open questions

1. **Queue depth.** 8 matches quic-go. Deeper hides more system-call jitter, but holds more buffers: 63 KiB each, pooled.
2. **The idle exit.** About 100 ms would keep idle connections lean without starting a goroutine per burst.
3. **The offload rule.** `moreToSend` alone, or also a minimum batch size, so a short batch is written inline.
4. **Counting async `EMSGSIZE` as loss.** Not as congestion is proposed, as for MTU probes. Could a peer, or a misbehaving middlebox, provoke repeated `EMSGSIZE` to hold a sender's window up? The path falls back to the minimum size on the first one, and later failures of the old size are stale. So a new fallback needs the path to grow again first: discovery has to validate a larger size before a larger batch can fail. A failure at the minimum size itself removes the connection, as it does today.
