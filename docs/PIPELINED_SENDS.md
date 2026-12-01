# Pipelined sends: design

Status: proposal, for review before code. Written 2026-12-01.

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

### A writer goroutine per socket

Each `UDPServer` socket gets a **writer**, started the first time the owner hands it a batch. It writes queued entries in order and reports each result back to the owner. It holds:
- a FIFO queue of entries, 8 deep as quic-go's;
- a completion list;
- an `available` signal.

An entry is a GSO batch: the pooled batch buffer, its segment size, its peer and its ECN marking. It also carries an identifier the owner uses to find the batch's packets (below).

The writer exits after a short idle time, so an idle dialed connection doesn't hold a goroutine and its stack. Each dialed connection has its own `UDPServer`, so this matters for idle memory (86 KiB a connection now).

### When to offload

Offloading adds a goroutine handoff: wakeups, and a little latency. That's worth paying only when the owner has more to do meanwhile. So the owner keeps writing inline, as today, unless both of these hold:
- **The connection still has data queued after the batch** (`Conn.moreToSend`, already used to decide whether to extend a batch). A lone RPC packet then never goes through the writer.
- **The writer's queue has room.** When it's full, the owner stops building for this pass and waits on `available`, as quic-go's loop does. It never blocks there: commands, receives and timers carry on.

**Ordering.** Once an entry is queued, every later write on that socket goes through the queue too, inline-eligible ones included, until the queue drains. So a socket's datagrams leave in the order they were built. That covers single packets, close packets and probes, so that a CONNECTION_CLOSE doesn't overtake data the writer still holds.

### Errors arrive late

Today a write is synchronous, so a rejected batch is still the newest packets of its space, and phase B1's exact rollbacks apply (`recovery.Sent.RejectBatch`, `RejectBatchECN`). With the writer, the owner may have built more packets by the time a result comes back. Those rollbacks then refuse, by design: they only roll back the newest packets.

The owner therefore remembers each queued batch's packets (`batchPacket` descriptors, as `rejectBatch` uses now) until its result arrives, and handles each kind of result like this:
- **Success:** release the buffer and the descriptors.
- **`EIO`, a device that can't segment:** the writer handles it alone, as `writeBatch` does now. It turns GSO off for the socket and writes the segments one at a time. The owner's view of the flag becomes atomic. If a single write fails partway through, the connection is removed, as today.
- **A rejected ECN marking (`EINVAL` on a marked batch):** the writer resends the batch unmarked straight away. The owner then withdraws the marking from those packets, and fails ECN on the path, with a new recovery operation that doesn't require them to be the newest (phase 1). Their accounting can still be corrected. No ACK can cover a packet before it's on the wire, and the retry puts it there.
- **`EMSGSIZE`, a path smaller than the batch's segment:** the packets never left. They're **declared lost now**, by a new recovery operation for a range anywhere in the ledger (phase 1), which re-queues their frames through the ordinary loss path. Like a lost MTU probe, this loss doesn't count as congestion. The path falls back to the minimum size and validates it, as the synchronous rollback does. The numbers also join the rejected set, so an ACK naming them fails (`rejectedNumbers` gains out-of-order insertion). quic-go simply carries on after `EMSGSIZE` and leaves the packets to loss detection. This is that, without waiting for the timer and without a spurious congestion response.
- **Any other error:** the connection is removed, as today.

Where the write is still inline, the synchronous rollbacks stay as they are. The new operations apply only to completions of queued entries.

### Shutdown and removal

- **Socket close:** the writer is stopped, and closing the socket interrupts a write in progress. The owner then releases every queued entry's buffer and descriptors.
- **A connection removed while it has entries queued:** they're still written (they're valid packets), and their results are discarded.
- **`UDPServer.Close`:** waits for the writer, as it waits for readers today.

### Scope

Linux GSO batches come first, since that's where the measured gap is. Two extensions are left for after measurement:
- single-packet writes on other platforms, macOS among them;
- receive-side work such as decryption, if the receiver's owner turns out to be the next bottleneck.

## Phases

| Phase | Delivers | Verified by |
|---|---|---|
| 1 | Recovery operations for packets that aren't the newest: declare a range lost without counting it as congestion; withdraw a range's ECN marking; out-of-order insertion into `rejectedNumbers`. | Recovery unit and model tests: ranges below newer packets; accounting (bytes in flight, ECN counters, history) equal to an independent model; ACKs naming the range fail; refusals for packets no longer in the ledger. |
| 2 | The writer: queue, completions, `available`, the offload rule, FIFO ordering, idle exit, async error handling, shutdown. | Transport tests with a fake writer that completes later and out of step with the owner. Each error kind with packets built after the batch. Ordering of inline and queued writes. Backpressure. Close with entries queued. A connection removed with entries queued. Idle exit. Suites on macOS and Linux, with `-race`. |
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
4. **Counting async `EMSGSIZE` as loss.** Not as congestion is proposed, as for MTU probes. Could a peer, or a misbehaving middlebox, provoke repeated `EMSGSIZE` to hold a sender's window up? The path falls back to the minimum size on the first one, so repeats need the minimum size itself to fail. That removes the connection today, and still would.
