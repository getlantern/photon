# Goroutine hand-offs: design

Status: steps 1 and 2 built (2026-12-03); see "Results and findings" at the end. Written 2026-12-03. Follows docs/SENDER_OWNER.md, whose "Results and findings" this builds on.

## Problem

**Photon gets slower as it gets more cores.** On a 4-vCPU droplet, with #113's socket buffers so that nothing drops, Bulk by `GOMAXPROCS`:

| GOMAXPROCS | photon MB/s | quic-go MB/s | ratio | photon CPU-ns/B | quic-go CPU-ns/B |
|---|---|---|---|---|---|
| 1 | 114 | 271 | 0.42 | 8.8 | 3.7 |
| 2 | **332** | 426 | **0.78** | **5.9** | 4.65 |
| 3 | 278 | 496 | 0.56 | 8.4 | 5.8 |
| 4 | 272 | 458 | 0.59 | 8.7 | 6.8 |

Two things stand out:
- **Photon peaks at two Ps.** From two to four its CPU per byte rises 47% and its throughput falls 18%. quic-go's rises to three Ps, then falls 8% at four, still 8% above its two-P figure.
- **On one P photon costs 2.4× quic-go per byte.** On one P every hand-off between goroutines is a switch.

Earlier work (docs/SENDER_OWNER.md) found that freeing the sending owner, with no window or pacing limit, gained only about 5%. CPU per packet isn't what's left.

### What the traces show

Execution traces (`-test.trace`, the same 2 × 64 MiB Bulk run for each implementation) count each goroutine wake-up, with the waker's stack, and each P started from idle:

| | photon | quic-go |
|---|---|---|
| goroutine wake-ups | 39,014 | 23,322 |
| idle Ps started (`Idle->Running`) | **6,169** | **1,478** |

Starting an idle P wakes an OS thread: a futex wake and a spinning M, costly on a VM. About a sixth of photon's wake-ups start one (16%), against 6% of quic-go's. With the deeper queue below, wake-ups fall but Ps started don't, so the share rises to a third (7,023 of 22,104). These are aggregate counts: they don't establish which wake-ups started which Ps. The explanation this design rests on is a hypothesis. Each hand-off that finds an idle P starts it, and more Ps mean more idle ones, so photon's CPU per byte rises with `GOMAXPROCS`. It fits the sweep above, and each step below tests it by counting Ps started.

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
- **The connection is notified through a one-slot channel, with a non-blocking send:** at most one notification is pending at a time. Packets that arrive before the connection takes it add no wake-up; one that arrives after it does adds one more. So a burst coalesces into one wake-up only while the connection is busy or not yet running.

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
- It shrinks only once load has gone, not whenever it drains. A bulk flow empties the queue at nearly every burst, so shrinking on each drain would reallocate on every burst and grow back on the next. The owner halves the ring only when it has used no more than a quarter of its capacity for a whole shrink interval (say one second), and never below 8 entries. The queue belongs to the `UDPServer`, so a listener's queue serves many connections and no connection's timer can be relied on to come back to it. The owner tracks the interval itself: while traffic flows, it compares the ring's high-water mark at the end of each receive turn, with no timer. When it is about to block in its main `select` with an enlarged ring and an empty queue, it arms a one-shot shrink timer in that `select`, so a ring left large after traffic stops still shrinks. Stopping or rearming that timer costs nothing while the ring is at its initial size. quic-go keeps its peak, but photon's idle-memory goal (about 86 KiB per connection) counts.
- A test runs a steady bulk flow and requires the ring's size to settle: no shrinks while the flow runs, and a return to 8 entries once it stops.
- An idle dialed connection holds 8 entries (about 1 KB) instead of 16; a bulk one grows to what it needs.

**Pushing.** The reader pushes a whole `recvmmsg` batch under one lock, not one datagram at a time. Near the bound, a batch goes in partly: the reader pushes as many datagrams as fit, keeps the rest in order, and waits for space before pushing them. It waits whenever the queue is full, so a batch that doesn't fit whole can't leave it stuck below the bound.

**Notifying.** The reader notifies the owner through a one-slot channel with a non-blocking send, so at most one wake-up is pending however much arrives. That saves wake-ups only while the owner is still busy with earlier packets: an idle owner still wakes once per pushed batch. With the batch push, that's one wake-up per `recvmmsg` call rather than one per datagram.

**Progress.** One notification can stand for far more than one burst. With 256 packets queued, the owner's receive turn of at most 64 datagrams (`maxReceiveBurst`) leaves at least 192 behind, and it has already consumed the notification. So the owner re-arms its own readiness while packets remain: after a turn that leaves the queue non-empty, it runs its send pass and commands as now, then takes another turn without waiting for a new notification. That keeps the fairness the burst bound gives sends and commands. The same rule frees a reader waiting for half-empty space, since the owner keeps draining.

A test drives the queue full, sends nothing more, and requires every packet to be processed across several bursts, and the blocked reader to resume. Another blocks two readers on a full queue, sends nothing more, and requires both to resume.

**When the queue is full:**
- **The choice.** quic-go drops; photon's reader blocks instead, leaving the datagrams in the kernel's socket buffer (7 MiB with #113). That keeps today's lossless hand-off between reader and owner, with a bound of 256 for a dialed connection and 1,024 for a listener. It is lossless only inside photon: while a reader is blocked, the kernel's buffer is finite, and if arrivals continue it fills and the kernel drops datagrams, as it does today when the channel is full. Blocking doesn't push back on the sender; congestion control does.
- **The block itself** waits on a space signal that the owner raises only when the queue goes from full to half empty, not on every dequeue.
- **Several readers.** One queue can have several readers feeding it: a listener with several sockets (`udp_server.go`, one `readSocket` per socket) and sockets registered later (`udp_socket_registration.go`). So the space signal is a broadcast, not a one-slot token, which would wake only one of them. It's a channel the owner closes and replaces, as `stream.Receive` already does for its readers' `ready`, so every blocked reader wakes. Each rechecks the queue's capacity under its lock and waits again if it's still full. No reader can be left blocked while there's room.

**Verification.**
- **Ordering, completion and close.** A differential test runs the queue against a channel model: the same datagrams in order, nothing lost, and close and stop semantics unchanged (`readerDone`, the stop path, sharded handoffs).
- **Sharded sockets.** `readSocket` delivers a sharded socket's datagrams straight into the owning shard's `UDPServer.packets` (`udp_server.go`, the `s.shards.owner` routing). That's the queue being replaced, so shard delivery adopts the new queue too: a reader pushes into, and waits on space in, the owning shard's queue, as it now sends on its channel.
- **Other channels.** The packet-handoff and reset-handoff channels (`packet_handoff.go`, `resetHandoffs`) and the forwarded channel keep their channels. They're off the bulk path in the traces.

### 2. Wake the application reader once per receive burst

During a `UDPServer` receive burst, `Receive.Push` marks the stream readable instead of waking the reader. The owner wakes every stream with new data once, when its receive burst ends: it already ends each burst with `signal()`.

**Only inside a burst.** Deferral is opt-in: the owner turns it on for a connection when a receive burst starts and flushes and turns it off when the burst ends. Every other path keeps today's immediate wake. An adapter that drives the engine itself calls `Conn.HandleDatagram` (`connection.go`) without `UDPServer.run`, so no burst-end `signal()` follows, and `Receive.ReadWait` promises a reader a notification whatever runtime drives it (`receive.go`). Outside a burst, `Push` wakes as now.

A reader blocked on a stream then wakes once for up to `maxReceiveBurst` datagrams. That's this proposal's behaviour, not quic-go's. In v0.65.0, `handleStreamFrameImpl` calls `signalRead()` for every accepted STREAM frame, and its one-slot channel only coalesces signals still pending: a quic-go reader can wake, read and park again within one burst.

**What counts as an update.** The pending-wake set takes every change that can let a blocked reader progress, not only new bytes:
- data;
- a FIN-only STREAM frame, which adds no bytes but must wake a reader to return EOF (`read_wait_test.go` requires it);
- a reset or cancellation, whose wakes stay immediate as now.

**Constraints.**
- **Fast enough for RPC.** The wake must reach the reader before the owner's next blocking `select`. An RPC's single-packet response then wakes the reader in the same owner turn as now.
- **No lost wake-up.** A reader that parks between the `Push` and the burst's end is woken.

**Verification.** The `-race` suite, the RPC benchmark (whose latency must not rise), a test counting the reader's wake-ups across a burst, and a test that a reader blocked on a connection driven through `HandleDatagram` alone still wakes on each datagram.

### 3. Measure, then decide on the rest

After steps 1 and 2, trace again. The remaining candidates:
- **The owner waking writers from `WaitConn` turns.** Each write turn is an owner command whose completion wakes the writer.
- **The socket reader's own netpoll wake-ups** (the "?" row in the traces).
- **Whether photon still declines beyond two Ps.**

If Ps started per byte are near quic-go's and throughput rises with Ps, the hand-off work is done. If not, the trace says which wake-up to take next.

## Validation

**The ratio, not absolute MB/s.** Every result is given as photon's ratio to quic-go measured on the same droplet, which run to run varies by about ±10%, plus the `GOMAXPROCS` sweep.

**Each step is its own PR,** measured as above. A step that doesn't measurably cut Ps started, or doesn't change throughput at two and four Ps, is dropped.

**Ceiling, not a forecast:** these are arithmetic from the sweep's table above, not predictions of what the steps will deliver. If photon held its two-P throughput at four Ps, 332 MB/s against quic-go's 458 there, it would be about 0.72× quic-go, against 0.59× now. Matching its two-P ratio of 0.78× would need about 357 MB/s, so photon would also have to scale beyond two Ps.

## Results and findings (2026-12-03)

Steps 1 and 2 were built, with the shrink described in step 1, and one difference from step 1's design: **the reader pushes each datagram of a `recvmmsg` batch on its own**, taking the queue's lock once per datagram, not the whole batch under one lock. Notifying still coalesces: a push notifies only when it makes the queue non-empty. Batch insertion is left for later; the figures below are without it. Figures are from a DigitalOcean c-4 droplet: Bulk at `-benchtime 30x`, three interleaved rounds of `main`, the branch and quic-go, at `GOMAXPROCS` 2 and 4. Traces are 2 × 64 MiB Bulk runs at four Ps.

### The hypothesis was wrong

The steps did what they were meant to: goroutine wake-ups halved. But Ps started from idle rose, and throughput barely moved.

| At four Ps | `main` | step 1 | steps 1 and 2 | quic-go |
|---|---|---|---|---|
| goroutine wake-ups | 41,000 | 23,800 | **20,200** | 23,500 |
| idle Ps started | 5,900 | 7,200 | **9,900** | 924 |
| … that then ran nothing | 29% | 34% | 40% | 35% |

With fewer wake-ups than quic-go, photon starts ten times as many Ps. So Ps started don't follow wake-ups. They follow idle Ps: a wake-up starts a P only when one is idle, and photon leaves more idle. During the transfer, photon's goroutines kept about 2.3 of 4 Ps busy, counting time in syscalls, against quic-go's 3.2. Removing wake-ups left still more idle, and the scheduler spun up more of them only to find nothing to run.

**The sending owner is saturated.** In 50 ms buckets of the transfer, counting both running and syscall time, it is 98–100% busy. About a quarter of that is `sendmsg`, which it makes itself. Counting running time alone, as a first pass did, hides this: every owner looks about three-quarters busy.

| Busy share during the transfer, four Ps | photon | quic-go |
|---|---|---|
| Sender: build, seal, process ACKs | **0.98** (owner, including its `sendmsg`) | 0.88 (`Conn.run`) |
| Sender: write to the socket | inside the owner | 0.49 (`sendQueue`) |
| Receiver: process | 0.80 (owner) | 0.72 |

The sender's path is blocked only by its congestion window: BBR holds it near 120 KB, with a smoothed RTT of about 330 µs against a minimum of about 55 µs. A larger window doesn't help. NewReno grows the window to 1.5–3 MB, the smoothed RTT grows to 1.4–3.3 ms, and Bulk falls 7%, because the owner has no time to spare. Photon's Bulk is bounded by the sending owner's work per byte, about 1.4 times quic-go's `Conn.run` before its syscalls, not by the number of hand-offs.

### Throughput and CPU

Medians of three rounds; photon's ratio to quic-go on the same droplet:

| | 2 Ps | 4 Ps | CPU per byte at 4 Ps |
|---|---|---|---|
| `main` | 0.72× | 0.55× | 10.3 ns |
| steps 1 and 2 | 0.74× | 0.56× | **9.9 ns (−4%)** |

The CPU saving is clear: the runs don't overlap. The throughput change, 2–3%, is within the droplet's noise. Photon still slows from two Ps to four.

### Kept anyway

The steps cost less CPU per byte and less memory at idle, and they remove the channel ping-pong the traces showed. They stay. What limits Bulk is the sending owner: taking `sendmsg` off it, and its per-byte work.
