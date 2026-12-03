# Goroutine hand-offs: design

Status: proposal, for review before code. Written 2026-12-03. Follows docs/SENDER_OWNER.md, whose "Results and findings" this builds on.

## Problem

**Photon gets slower as it gets more cores.** On a 4-vCPU droplet, with #113's socket buffers so that nothing drops, Bulk by `GOMAXPROCS`:

| GOMAXPROCS | photon MB/s | quic-go MB/s | ratio | photon CPU-ns/B | quic-go CPU-ns/B |
|---|---|---|---|---|---|
| 1 | 114 | 271 | 0.42 | 8.8 | 3.7 |
| 2 | **332** | 426 | **0.78** | **5.9** | 4.65 |
| 3 | 278 | 496 | 0.56 | 8.4 | 5.8 |
| 4 | 272 | 458 | 0.59 | 8.7 | 6.8 |

Two things stand out:
- **Photon peaks at two Ps.** From there its CPU per byte rises 47%, and quic-go's throughput keeps rising.
- **On one P photon costs 2.4× quic-go per byte.** On one P every hand-off between goroutines is a switch.

Earlier work (docs/SENDER_OWNER.md) found that freeing the sending owner, with no window or pacing limit, gained only about 5%. CPU per packet isn't what's left.

### What the traces show

Execution traces (`-test.trace`, the same 2 × 64 MiB Bulk run for each implementation) count each goroutine wake-up, with the waker's stack, and each P started from idle:

| | photon | quic-go |
|---|---|---|
| goroutine wake-ups | 39,014 | 23,322 |
| idle Ps started (`Idle->Running`) | **6,169** | **1,478** |

Starting an idle P wakes an OS thread: a futex wake and a spinning M, costly on a VM. About a sixth of photon's wake-ups start one (16%), against 6% of quic-go's. With the deeper queue below, wake-ups fall but Ps started don't, so the share rises to a third (7,023 of 22,104). With more Ps there are more idle ones to start, which is why photon's CPU per byte rises with `GOMAXPROCS`.

Photon's wake-ups, by waker (`scratchpad trace-wakers.py` over `go tool trace -d=parsed`):

| Waker | Wakes | quic-go's counterpart |
|---|---|---|
| Owner → socket reader (`UDPServer.run`: the burst's receive, 8,717; the main `select`, 3,222) | 11,939 | none: its listener never blocks |
| Stream data → application reader (`stream.Receive.Push` → `wakeLocked`) | 11,055 | `ReceiveStream.signalRead`: 3,237 |
| Socket reader → owner (`readSocket`) | 4,292 | `Conn.queuePacket`: 1,083 |
| Application read → owner (`Receive.ReadWait`) | 3,225 | `ReceiveStream.Read`: 2,584 |

### Why

**The socket reader and the owner share a fixed Go channel.** Its depth is 64 for a listener and 16 for a dialed connection, and each entry is a 144-byte `receivedUDP`. The reader sends every datagram of a `recvmmsg` batch into it, one at a time.

When the channel is full the reader blocks. Each datagram the owner then takes frees a slot and wakes the reader, which reads, fills the channel and blocks again. Every hand-off wakes one side or the other, often on an idle P.

quic-go's per-connection queue (`receivedPacketQueue`) works differently:
- **A ring buffer behind a mutex,** starting at 8 entries and doubling as needed up to 256 (`MaxConnUnprocessedPackets`; 1,024 for a server's queue before the handshake).
- **The listener never blocks:** past 256 it drops the packet.
- **The connection is notified through a one-slot channel, with a non-blocking send:** a burst of packets wakes it at most once.

**The owner wakes the application reader on every `Push`,** one per STREAM frame (`Receive.Push` defers `wakeLocked`). The reader wakes, takes a packet or two, and parks again. Measured on the droplet, photon's reads average about 15 KB, against quic-go's 44 KB.

### Sizing

Raising a dialed connection's channel to 64, 256 or 1,024 entries, over three 30-iteration runs:

| Depth | Bulk | CPU per byte |
|---|---|---|
| 64 | +3% | −4% |
| 256 | +5% | −6% |
| 1,024 | +5–7% | −6% |

At 1,024, wake-ups fell from 39,014 to 22,104, below quic-go's. But Ps started stayed at about 7,000, and photon still slowed beyond two Ps (334 MB/s at two, 291 at four). The queue removes one ping-pong. The reader wake-ups per packet and the hand-off pattern remain.

## Design

Each step is measured by:
- **Ps started per byte,** from a trace;
- **the `GOMAXPROCS` 1–4 sweep;**
- **the scoreboard over five interleaved rounds,**

not throughput alone. The target is photon's throughput not falling as Ps are added.

### 1. A growable receive queue with a coalesced notification

**The queue.** The channel between socket readers and their owner becomes a ring buffer behind a mutex, as quic-go's is:
- It starts at 8 entries and doubles under load, up to a bound.
- When drained, it shrinks back to its initial size. quic-go keeps its peak, but photon's idle-memory goal (about 86 KiB per connection) counts.
- An idle dialed connection holds 8 entries (about 1 KB) instead of 16; a bulk one grows to what it needs.

**Pushing.** The reader pushes a whole `recvmmsg` batch under one lock, not one datagram at a time.

**Notifying.** The reader notifies the owner through a one-slot channel with a non-blocking send, so at most one wake-up is pending however much arrives. The owner's loop drains the queue in bursts, as now.

**When the queue is full:**
- **The choice.** quic-go drops; photon's reader blocks instead, leaving the datagrams in the kernel's socket buffer (7 MiB with #113). That keeps today's lossless back-pressure, with a bound of 256 for a dialed connection and 1,024 for a listener.
- **The block itself** waits on a one-slot "space" channel that the owner signals only when the queue goes from full to half empty, not on every dequeue.

**Verification.**
- **Ordering, completion and close.** A differential test runs the queue against a channel model: the same datagrams in order, nothing lost, and close and stop semantics unchanged (`readerDone`, the stop path, sharded handoffs).
- **Sharing with handoff and sharded sockets.** The queue is also the forwarded-datagram path's for sharded sockets and packet handoff (`shard_server.go`, `packet_handoff.go`). Those keep their channels unless the trace shows them in the bulk path; this design changes only the socket-reader-to-owner queue.

### 2. Wake the application reader once per receive burst

`Receive.Push` marks the stream readable instead of waking the reader. The owner wakes every stream with new data once, when its receive burst ends: it already ends each burst with `signal()`.

A reader blocked on a stream then wakes once for up to `maxReceiveBurst` datagrams, as quic-go's reader does through its one-slot `readChan`.

**Constraints.**
- **Fast enough for RPC.** The wake must reach the reader before the owner's next blocking `select`. An RPC's single-packet response then wakes the reader in the same owner turn as now.
- **No lost wake-up.** A reader that parks between the `Push` and the burst's end is woken.

**Verification.** The `-race` suite, the RPC benchmark (whose latency must not rise), and a test counting the reader's wake-ups across a burst.

### 3. Measure, then decide on the rest

After steps 1 and 2, trace again. The remaining candidates:
- **The owner waking writers from `WaitConn` turns.** Each write turn is an owner command whose completion wakes the writer.
- **The socket reader's own netpoll wake-ups** (the "?" row in the traces).
- **Whether photon still declines beyond two Ps.**

If Ps started per byte are near quic-go's and throughput rises with Ps, the hand-off work is done. If not, the trace says which wake-up to take next.

## Validation

**The ratio, not absolute MB/s.** Every result is given as photon's ratio to quic-go measured on the same droplet, which run to run varies by about ±10%, plus the `GOMAXPROCS` sweep.

**Each step is its own PR,** measured as above. A step that doesn't measurably cut Ps started, or doesn't change throughput at two and four Ps, is dropped.

**Expected:** if photon stopped declining beyond two Ps, it would be near its two-P figure: about 0.78× quic-go at four Ps, against 0.59× now.
