# The cost of the stream API: design

Status: proposal, for review before code. Written 2026-12-15. Follows docs/ASYNC_WRITES.md and docs/WAKEUPS.md, which took stream calls off the owner's critical path. This document is about what those calls still cost in instructions.

## Problem

On a DigitalOcean c-4 droplet (Linux 6.8, main 57a0205), the scoreboard's RPC row uses 1.33× quic-go v0.65's CPU per call. photon executes **188 k user-space instructions per call against quic-go's 107 k**. Instruction counts were taken with `perf stat -e instructions:u` and attributed with `perf record -e instructions:u -g`, over 20,000 calls.

Two things are no longer the cause:
- **Goroutine handoffs** are at parity since WAKEUPS phases A and B.
- **Packets:** photon now sends half as many per call as quic-go, 2.0 datagrams against 4.0, because its ACKs ride on the data.

The gap is instructions: work photon's code does that quic-go's doesn't.

**What the stream API costs**, per call, client and server together, matching each photon operation with quic-go's equivalent wherever that work runs:

| Operation | photon | quic-go | Gap |
|---|---|---|---|
| `Read` (the server reads a header and then to EOF, the client to EOF) | 11.1 k | 2.2 k | **+9.0 k** |
| Write path: `Write`, `Close`, and the owner's commit of staged bytes (`drainStream`, `writeStream`). For quic-go: `Write`, `Close`, and building STREAM frames at packet time (`AppendStreamFrames`) | 11.2 k | 6.3 k | +4.9 k |
| Accept: `AcceptStream` and the owner command that answers it. For quic-go: `AcceptStream` and creating the incoming stream (`GetOrOpenStream`) | 8.2 k | 4.7 k | +3.5 k |
| Release after both directions end (`autoReleaseStream`). For quic-go: `DeleteStream` and `onStreamCompleted` | 4.3 k | 2.0 k | +2.3 k |
| Open: `OpenStreamSync` and the owner creating the claimed stream (WAKEUPS phase C). For quic-go: `OpenStreamSync` | 4.8 k | 4.4 k | +0.5 k |
| Incoming STREAM frames (`handleStreamFrame`) | 4.6 k | 5.9 k | −1.3 k |
| **Total** | | | **about +19 k** |

So the stream API accounts for about a quarter of the 81 k gap. The rest is per-packet engine work on the owner (receive +19 k, send +14 k, loop +11 k) and the scheduler (+9 k), which other work addresses (#177 and its successors). A first estimate of 40% compared application goroutines with application goroutines. That overstated it, because quic-go does stream creation and frame building in its connection loop.

**Where `Read`'s 11.1 k goes:**

| Part | Instructions per call |
|---|---|
| The copy and credit check under the receive mutex (`Receive.ReadWait`) | 2.5 k |
| The deadline wrapper (`streamDeadline.run`): two mutex rounds, `opContext` enter and leave, an `opContext` allocated per stream, the read gate | ~3.5 k |
| The wait when nothing is buffered: a four-way `select` on the stream's `ready` channel, the operation's context, the stream's receive context and the connection's context, plus lazily made `Done` channels | ~2.9 k |
| Telling the owner about consumption (`Conn.NoteRead` and `UDPServer.Nudge`, whose dedup set is a map) | ~2.0 k |
| `errors.Is` and `opContext.Err` | ~0.7 k |

quic-go's `Read` takes the stream's mutex, copies, and waits on one channel, `readChan`, plus a deadline timer only when a deadline is set.

**The write path** pays three costs:
- **The same deadline wrapper** on `Write` and `Close`.
- **Ending the send context:** `Close` cancels it at once (ASYNC_WRITES), and that cancellation costs 1.1 k (`context.WithCancelCause`'s cancel func).
- **A second copy and a queued item:** the owner copies staged bytes into the engine and queues one `sendItem` per commit. quic-go copies once, into the stream, and builds frames at packet time.

**Accept** is a parked command on the owner. The application submits it, the owner runs it (`Conn.stream.func1`, 3.0 k) and replies over a channel. quic-go's acceptor takes a prepared stream under a mutex.

## Measuring the parts

Each phase below is judged by user-space instructions per call: `perf stat -e instructions:u` on a fixed 20,000-call run, three interleaved runs per side, medians.
- **Why instructions:** they vary about 0.3% between runs. The wall-clock A/B resolves only about ±1%, and most single cuts here are worth 1–5%.
- **Wall-clock check:** each phase is then confirmed with nine interleaved scoreboard rounds of RPC, Bulk and handshake, which must show no regression.
- **Tools:** the scripts are those used for #177, and they should be checked in with the first phase.

## Design

The principle is quic-go's: a stream call pays for the work it asks for, with nothing for cases that don't apply to it. No deadline set means no deadline machinery, and one way to be woken means one channel.

### Phase 1: `Read` without the wrapper and the wide wait

**The deadline wrapper becomes conditional.** `streamDeadline` keeps today's semantics: a deadline set while an operation waits applies to that operation, and an expired deadline fails the call before it reads.
- **The common case:** a stream with no deadline ever set skips `run`'s generation bookkeeping, `opContext` enter and leave, and the `opContext` allocation. An atomic "deadline ever set" flag on the direction decides.
- **A deadline set while a read waits:** the read is woken. That already happens today, through `set`, which cancels the waiting operation's context. In the new form, `set` closes a per-direction "deadline changed" channel, made lazily, only when a reader is waiting.

**One channel to wait on.** Today `ready` closes on data, FIN, reset and `CancelRead` (`Receive.wakeLocked`), but not when the connection ends or early data is rejected. Those arrive through the receive context, which is why `Read` selects on four channels.
- **The change:** every terminal event reaches `Receive.Cancel`. The connection's end (`releaseTransportBuffers`, `stopReads`), rejection and attach failure (`stream.go`, `local_open.go`) cancel each open stream's receive state, which closes `ready`.
- **The wait:** `Read` then waits on `ready` alone, or on `ready` and the deadline channel when a deadline is set.
- **The rule this needs, which phase 1's tests pin down:** after any terminal event, a waiting reader wakes and finds a terminal error.

**A cheaper nudge.** `UDPServer.Nudge` deduplicates through a map under a mutex. A per-connection atomic "nudged" flag replaces the map lookup: set by compare-and-swap before listing the connection, cleared by the owner when it takes the list. Writes, closes and reads all nudge, so this cut applies to each of them.

**Predicted effect:** `Read` from 11.1 k to about 5 k per call. The copy and credit stay; the wrapper and most of the wait go. That's about −6 k instructions, **−3% per call**. Writes share the wrapper and nudge cuts, for about −1.5 k more.

### Phase 2: accept without a round trip

This is the queue WAKEUPS listed under "Later", with its constraints unchanged:
- **A bounded queue:** at most 16 prepared streams per direction.
- **Lazy IDs:** a high stream ID mustn't allocate the IDs below it (`TestMaxStreamIDDoesNotAllocatePrecedingStreams`).
- **Not accepted until dequeued:** a prepared stream holds its stream-count credit until the application takes it.

`AcceptStream` takes the first prepared stream under the queue's mutex and nudges the owner, which completes acceptance on its next turn. That replaces the parked command, its reply and the owner's map work.

**Predicted effect:** accept from 8.2 k to about 5 k, **−1.7%**. WAKEUPS deferred this because accept's handoff isn't on the critical path. The case for it now is instructions, not latency.

### Phase 3: STREAM frames built at packet time

Writes copy twice today:
1. `Write` copies into the stream's staging buffer, on the application's goroutine.
2. The owner copies staged bytes into the engine's send buffer (`stream.Send`) and queues a `sendItem`, a heap object holding a boxed `wire.Frame`, per commit. Each packet then carries one such item, or a split of one.

quic-go copies once, into the stream, and its packer pulls STREAM frames from the streams with data when it builds a packet.

**The change:**
- **`stream.Send` gets a mutex,** as `stream.Receive` did in WAKEUPS phase B.
- **One copy:** `Write` appends directly to the engine's send buffer, the single copy. That removes staging, so `drainStream` and the per-commit item go too.
- **Built at packet time:** the packer takes frames from the streams with sendable data when it builds a packet, as `nextPacketOnPathSelection` takes queued items today.
- **The sent record:** each in-flight STREAM range is recorded against its packet as `(stream, offset, length, fin)`. ACK and loss then act on the stream's ranges rather than on items.

**Why it's the largest phase:** it replaces the item model that loss recovery, retransmission, priorities, path sharing and reinjection (`path_share.go`, `path_reinject.go`), partial reset and the reliable boundary all use for STREAM data. Control frames and DATAGRAMs keep the item model.

**Predicted effect:**
- **RPC:** about −5 k, **−2.5%**, from removing the drain and the per-commit item.
- **Bulk:** the same costs are a measured share of its send path. In the rung-1 profile, `enqueue`, `writeStream` and `newWriteEntry` allocate 88 MB of the 166 MB per Bulk run, and the commit path's own code (`writeStream`, `Send.WriteBuffer`, `reserveStreamItem`, `enqueue`) takes about 2% of its cycles before counting those allocations. Expect Bulk CPU per byte −2 to −4%.

**What this phase does not claim:** that boxed frames are cache misses. The inline-frame experiment of 2026-12-14 removed one allocation per packet and measured no change. The gain claimed is fewer instructions and allocations, and each is measured.

### Phase 4: release

Releasing a stream once both directions end costs 4.3 k per call, against quic-go's 2.0 k. Before designing anything, phase 4 profiles release on its own: `ReleaseStream`, `autoReleaseStream`, and the credit and map work they do. Its prediction comes from that profile.

## Phases

| Phase | Delivers | Verified by |
|---|---|---|
| 1 | Conditional deadline wrapper; one wait channel, with every terminal event reaching `Receive.Cancel`; an atomic nudge flag | **Existing suites** under `-race`, unsharded and sharded: receive, deadlines, partial reset delivery, 0-RTT rejection, connection close during a blocked `Read`, interop. **New tests:** a deadline set while a `Read` waits wakes it; a `Read` blocked when the connection ends, early data is rejected or attach fails returns the terminal error; repeated nudges from many goroutines list the connection once and lose no drain. **Measures:** instructions per call, then the scoreboard. |
| 2 | Bounded accept queue of prepared streams, accepted on dequeue | **Accept suites**, stream-credit release, 0-RTT rejection, `TestMaxStreamIDDoesNotAllocatePrecedingStreams`. **New tests:** a high stream ID prepares at most the bound; a queued stream reset before dequeue isn't released and returns no credit. **Measures:** instructions and the scoreboard. |
| 3 | `stream.Send` with a mutex; one copy on `Write`; STREAM frames built at packet time; per-range sent records | **The full suites,** especially loss, retransmission, priorities, multipath sharing and reinjection, partial reset, reliable boundary, `WriteWithLimit`, `TryWriteAll`, `WaitAcknowledged`. **Measures:** allocations and instructions per call and per byte, every scoreboard row. |
| 4 | Release, from its own profile | **Release and credit suites.** **Measures:** instructions. |

**Success:** the stream API's share of the RPC gap, about 19 k instructions per call, falls to about 5 k. That would make photon's RPC instructions per call about 1.6× quic-go's, from 1.75×. On its own this doesn't reach parity. It's one of three fronts, with the owner's per-packet send and receive costs (+33 k) and the loop (+11 k).

## Open questions

1. **Order.** Phase 1 is the largest share for the least risk, and phase 3 the largest change. The proposed order is 1, 2, 3, 4. Phase 3 could go first if Bulk matters more than RPC right now, since it's the only phase with a predicted Bulk gain.
2. **Phase 3's sent record.** The STREAM ranges could be recorded per packet in the packet ledger (`recovery.Packet`), or in a side table keyed by packet number. The ledger keeps loss handling in one place, but makes every packet record larger. The side table keeps `recovery.Packet` at 144 bytes.
3. **Keeping staging as an option.** Staging lets a writer return without the engine's lock. With phase 3, `Write` contends with the owner's packer for the stream's mutex. quic-go accepts that contention. Should photon keep staging for streams with several writers?
