# The cost of the stream API: design

Status: written 2026-12-15 as a proposal. Phases 1 and 2 are delivered (#179, #181); phase 3 was re-evaluated on 2026-12-20 and stays deferred ([Phase 3, re-evaluated](#phase-3-re-evaluated-2026-12-20)). Follows docs/ASYNC_WRITES.md and docs/WAKEUPS.md, which took stream calls off the owner's critical path. This document is about what those calls still cost in instructions.

## Problem

On a DigitalOcean c-4 droplet (Linux 6.8, main 57a0205, before #177), the scoreboard's RPC row uses 1.33× quic-go v0.65's CPU per call. photon executes **188 k user-space instructions per call against quic-go's 107 k**. Instruction counts were taken with `perf stat -e instructions:u` and attributed with `perf record -e instructions:u -g`, over 20,000 calls. #177 has since cut about 3% of photon's RPC instructions, mostly in the owner's send path, so each phase below is measured against a fresh baseline, not these figures.

Two things are no longer the cause:
- **Goroutine handoffs** are at parity since WAKEUPS phases A and B.
- **Packets:** photon now sends half as many per call as quic-go, 2.0 datagrams against 4.0, because its ACKs ride on the data.

The gap is instructions: work photon's code does that quic-go's doesn't.

**What the stream API costs**, per call, client and server together, matching each photon operation with quic-go's equivalent wherever that work runs:

| Operation | photon | quic-go | Gap |
|---|---|---|---|
| `Read` (the server reads a header and then to EOF, the client to EOF) | 11.1 k | 2.2 k | **+8.9 k** |
| Write path: `Write`, `Close`, and the owner's commit of staged bytes (`drainStream`, `writeStream`). For quic-go: `Write`, `Close`, and building STREAM frames at packet time (`AppendStreamFrames`) | 11.2 k | 6.3 k | +4.9 k |
| Accept: `AcceptStream` and the owner command that answers it. For quic-go: `AcceptStream` and creating the incoming stream (`GetOrOpenStream`) | 8.2 k | 4.7 k | +3.5 k |
| Release after both directions end (`autoReleaseStream`). For quic-go: `DeleteStream` and `onStreamCompleted` | 4.3 k | 2.0 k | +2.3 k |
| Open: `OpenStreamSync` and the owner creating the claimed stream (WAKEUPS phase C). For quic-go: `OpenStreamSync` | 4.8 k | 4.4 k | +0.5 k |
| Incoming STREAM frames (`handleStreamFrame`) | 4.6 k | 5.9 k | −1.3 k |
| **Total** | | | **about +19 k** |

So the stream API accounts for about a quarter of the 81 k gap. The rest is per-packet engine work on the owner (receive +19 k, send +14 k, loop +11 k), the scheduler (+9 k), and about 9 k elsewhere: the socket reader, the benchmark's own goroutines and the runtime outside the scheduler. Other work addresses those (#177 and its successors). A first estimate of 40% compared application goroutines with application goroutines. That overstated it, because quic-go does stream creation and frame building in its connection loop.

**Where `Read`'s 11.1 k goes.** The parts are inclusive estimates from different stack frames, scaled to the measured total:

| Part | Instructions per call |
|---|---|
| The copy and credit check under the receive mutex (`Receive.ReadWait`) | ~2.4 k |
| The deadline wrapper (`streamDeadline.run`): two mutex rounds, `opContext` enter and leave, an `opContext` allocated per stream, the read gate | ~3.3 k |
| The wait when nothing is buffered: a four-way `select` on the stream's `ready` channel, the operation's context, the stream's receive context and the connection's context, plus lazily made `Done` channels | ~2.8 k |
| Telling the owner about consumption: `Conn.NoteRead` and `UDPServer.Nudge`, each deduplicating through a map under a mutex | ~1.9 k |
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

**Delivered** in #179, merged after this proposal was written. It measured −2.6% of RPC user instructions, and on wall-clock time RPC latency −3.0% and CPU −2.9%, with no regression on Bulk or handshake. Measured against main d0a025c, which includes #177; this document's other figures predate #177. Building it changed two things from the design below:
- **`Conn.Close` uses a new `Receive.Stop`, not `End`.** `End` would replace an earlier failure's or `CancelRead`'s error.
- **A woken read checks for a deadline before reading anything,** on every path after its wait or its registration. Review found two races where an expired deadline lost to data arriving meanwhile.

The design follows as proposed, corrected where the build changed it.

**The deadline wrapper becomes conditional.** `streamDeadline` keeps today's semantics: a deadline set while an operation waits applies to that operation, and an expired deadline fails the call before it reads.
- **The common case:** a stream with no deadline ever set skips `run`'s generation bookkeeping, `opContext` enter and leave, and the `opContext` allocation. An atomic "deadline ever set" flag on the direction decides.
- **A deadline set while a read waits:** the read must wake. Today `set` cancels the waiting operation's context. In the new form, `set` publishes the deadline, sets the flag, and then wakes the stream's receive state (a `Receive.Wake` that takes the receive mutex and closes `ready` without changing anything else). The woken reader loops, finds the flag set, and takes the deadline path, which re-checks the deadline before reading and waits on `ready` and a deadline timer from then on. `set` needs no record of which readers wait, because waking `ready` reaches all of them.
- **The order that makes the wake reliable.** A reader must hold its wait channel before it checks the flag for the last time. Otherwise `set` could run between that check and the channel's creation, close nothing (no `ready` yet), and leave the reader asleep past its deadline. So:
  1. `ReadWait` creates or returns `ready` under the receive mutex, as today.
  2. Only then does the reader load the flag.
  3. If the flag is set, the reader takes the deadline path, and every wait on that path arms the deadline timer. Otherwise it waits on `ready`.

  Why that's enough: `set` stores the flag before `Wake` takes the mutex. If the reader's load in step 2 missed the flag, `Wake` ran after step 1, and found and closed the reader's channel. Phase 1 tests both interleavings: a reader already waiting when the deadline is set, and a deadline set between `ReadWait`'s return and the wait.
- **Writers:** a `Write` or `Close` blocked on the stream's write gate or on staging room keeps today's path. Those waits are rare and off the RPC path, and the wrapper's cost there doesn't matter.

**One channel to wait on.** Today `ready` closes on data, FIN, reset and `CancelRead` (`Receive.wakeLocked`), and almost every terminal event already reaches it:
- **A failing connection:** `Conn.fail` ends every stream's receive state (`Receive.End`, connection.go).
- **Rejected early data:** cancels it (`early.go`).
- **Attach failure:** cancels it (`local_open.go`).

The one exception is `Conn.Close` without a failure, the endpoint shutting down. It ends the connection's lifetime context but leaves receive state alone, and that's why `Read` also selects on the receive context and the connection's context.
- **The change:** after `Conn.Close` cancels the lifetime context, it stops every open stream's receive state with `Receive.Stop(ErrEndpointClosed)`. A woken reader therefore finds the context's cause already set, and reports it as the old wait on the connection's context did. Neither `End` nor `Cancel` fits:
  - **`End`** would replace an earlier `CancelRead` or failure error with the shutdown's.
  - **`Cancel`** would fail a complete stream that is still readable to EOF.

  `Stop` leaves an earlier error in place and wakes the reader. A read that would then wait returns the connection's cause.
- **The wait:** `Read` then waits on `ready` alone, or on `ready` and a deadline timer when a deadline is set.
- **The rule this needs, which phase 1's tests pin down:** after any terminal event, a waiting reader wakes, and then gets exactly today's outcome for that event:
  - **`Receive.End`** (connection failure, and now endpoint shutdown): an incomplete stream returns the terminal error; a complete one stays readable to EOF; a completed partial reset keeps its reset outcome.
  - **`Receive.Cancel`** (rejected early data, attach failure, `CancelRead`): reads fail with the cancellation error, even with complete data buffered, as today.

**Cheaper notes and nudges.** Both steps deduplicate through a map under a mutex:
- **`UDPServer.Nudge`**, per connection: a per-connection atomic "nudged" flag replaces the map, set by compare-and-swap before listing the connection and cleared by the owner when it takes the list.
- **`Conn.NoteRead`**, per stream (`readsSet`): a per-stream atomic "listed" flag replaces it in the same way.

Writes, closes and reads all nudge, so the first cut applies to each of them. The draining read in every call pays for the second.

**Predicted effect:** `Read` from 11.1 k to about 5 k per call. The copy and credit stay; the wrapper, most of the wait, and the map work in notes and nudges go. That's about −6 k instructions, **−3% per call**. Writes share the wrapper and nudge cuts, for about −1.5 k more.

### Phase 2: accept without a round trip

This is the queue WAKEUPS listed under "Later", with its constraints unchanged:
- **A bounded queue:** at most 16 prepared streams per direction.
- **Lazy IDs:** a high stream ID mustn't allocate the IDs below it (`TestMaxStreamIDDoesNotAllocatePrecedingStreams`).
- **Not accepted until dequeued:** a prepared stream holds its stream-count credit until the application takes it.

- **Dequeue:** `AcceptStream` takes the first prepared stream under the queue's mutex and lists it as taken. As built (#181), it doesn't wake the owner, except for a stream whose receive side has already ended in a reset (below): the owner accepts taken streams on its next turn for any reason, since `takeNudged` runs every turn. Waking it on every accept measured about 4% more instructions and cycles on RPC.
- **Completing acceptance:** on the owner, the connection's prepare hook does it, the hook that already creates claimed streams (WAKEUPS phase C, `Conn.createClaimed`, registered with `SetPrepare`). It runs before any keyed command and in every drain. It accepts the taken streams in the engine, enables their auto-release as today's accept does, and refills the queue.
- **Filling the queue when streams arrive:** the prepare hook alone isn't enough. Receive activity runs a connection's drain only while a drain is parked (`touchKeyed`, `drainParked`), so a peer opening a stream wouldn't reach the hook, and an acceptor waiting on an empty queue would sleep until unrelated work woke the owner. The owner therefore also prepares streams where it learns of them: when handling a frame makes a new stream acceptable (`handleStreamFrame` and its peers), it fills the queue up to its bound and wakes the acceptor, independent of dequeues and drains.
- **Watchers attach at prepare:** the owner attaches a stream's watchers when it prepares it, and the engine lets a *prepared* stream be watched, notified and kept readable at teardown as an accepted one is (`handedOut`). So the peer's FIN, RESET_STREAM and STOP_SENDING reach the handle as the owner handles them (a FIN's final size at once; the receive context ends once every byte through it has arrived), whether or not the application has taken the stream yet. Only release still requires the engine's accept, which is what holds the credit. As built (#181): this replaced attaching on accept, which left every peer event between prepare and the owner's next turn racing the take (three review rounds of such races).
- **Before acceptance completes:** a stream taken but not yet accepted is usable at once:
  - **Reads** go to its receive state directly. The read that first finds the stream drained reports to the owner, as for any stream, which brings it to accept and release the stream.
  - **Writes** stage as usual, and their nudge brings the owner, which accepts the stream before it drains them.
  - **Release** waits for the engine's accept. Taking a stream whose receive side has already ended in a reset (its receive state reports the reset as its terminal result) wakes the owner at once to complete acceptance, even if the application never reads it, and so make release possible. A RESET_STREAM_AT whose reliable prefix is still incomplete takes the deferred path, like any open stream; a buffered prefix still has to be read before release, and the read that drains it reports to the owner; `AcceptPrepared` then releases a stream that's already finished (an unfinished send side still holds it). Release frees the stream's storage; replacement credit for the peer follows the existing rules, so with `RequireStreamCreditRelease` it still waits for the application's `ReleaseStreamCredit`.
- **An empty queue:** `AcceptStream(ctx)` waits on the queue's channel, which the owner closes when it adds a prepared stream, when early data is rejected (a waiter woken by the rejection reports it even if recovery has since finished), and when the connection ends; and on the caller's `ctx`. A cancelled or expired `ctx` returns its error and leaves the queue alone (checked under the queue's mutex). The connection's end is the engine's (`Ended`), not the application's `ConnContext`, as with the owner's accept; on it the owner drops the streams nobody took (`Unprepare`), so teardown keeps no buffer for them.

That replaces the parked command, its reply and the owner's map work.

**Predicted effect:** accept from 8.2 k to about 5 k, **−1.7%**. WAKEUPS deferred this because accept's handoff isn't on the critical path. The case for it now is instructions, not latency.

### Phase 3: STREAM frames built at packet time

What a write costs today depends on its size:
- **Writes under 32 KiB (`largeWrite`), as in RPC, copy twice:**
  1. `Write` copies into the stream's staging buffer, on the application's goroutine.
  2. The owner copies staged bytes into the frame's storage (`stream.Send.WriteBuffer`, which takes ownership of it) and queues a `sendItem`, a heap object holding a boxed `wire.Frame`, per commit. Each packet then carries one such item, or a split of one.
- **Writes of 32 KiB or more, as in Bulk, which writes 64 KiB at a time, copy once.** They skip staging and commit directly into frame storage. They still pay for a `sendItem` and a boxed frame per frame, and for the commit path that builds them.

So phase 3 saves different things in the two cases. For small writes it removes a copy as well as the items. For large writes, the copy is already single, and the gain is only the items, their allocations and the commit work.

quic-go copies once, into the stream, and its packer pulls STREAM frames from the streams with data when it builds a packet.

**What doesn't exist yet: a per-stream send buffer.** `stream.Send` holds offsets, limits and state, not bytes. Today the bytes live in each queued frame's storage (`WriteBuffer` takes ownership of it), and a retransmission resends that frame. Recording ranges instead means the bytes must live in the stream until the peer acknowledges them. So phase 3 adds that buffer:
- **Ownership:** an ordered list of pooled chunks, owned by the stream. `Write` appends to it under the stream's mutex.
- **Trimming:** ACKs trim it. Acknowledged ranges are tracked per stream, and a chunk returns to the pool once every byte in it is acknowledged.
- **Retransmission:** loss marks the range for retransmission, and the packer reads it back from the buffer. Loss subtracts the ranges already acknowledged first. Multipath reinjection (`path_reinject.go`) can put the same bytes in two packets at once, so one copy may be acknowledged, and its chunk freed, before the other is declared lost. Only the unacknowledged remainder is retransmitted, and only from chunks the stream still holds.
- **Bound: not designed here.** How the buffer's bytes are charged and released is the hard part of phase 3. Six review rounds on this proposal each found a flaw in a concrete scheme, and then in a list of rules meant to constrain one, because the rules interact. So phase 3 gets its own design document, written alongside a prototype of the accounting, where tests settle those interactions. What follows is a checklist of what that design must handle, gathered from the reviews. It doesn't claim that any particular combination of rules is consistent.
  - **Admission and its budgets.** Today stream data is admitted against `availableStreamBytes`, under `streamSendLimit` (`reliable_boundary.go`), shared with control frames and reset reservations. A new STREAM frame's charge is applied in `enqueue` (`connection.go`). How it is computed, and when charges grow after admission, is in `streams.go`, `stream_item.go`, `stream_item_partial.go`, `stream_prefix_plan.go` and `partial_reset_send.go`.
  - **The control reserve.** A frame queued through `enqueue` that doesn't fit, such as MAX_DATA (`queueCredit`), fails the connection (`connection.go`). Others degrade instead: on the path engine a PATH_RESPONSE goes to an 8-slot per-path side queue and fails only past it (`path_response_queue.go`), path-limit and path-CID advertisements are deferred (`path_limits.go`), and keepalive PINGs are skipped (`keepalive.go`). So stream data must never charge into `controlReserve`, including growth after admission.
  - **Isolation.** Streams the peer has stopped crediting must not stall writers on other streams (`TestStarvedStreamsDontBlockOthers`, `send_staging.go`).
  - **Exactly-once release.** Each charge is released exactly once, across acknowledgements, reinjection and spurious retransmission (the same bytes acknowledged twice), acknowledgements after a discard, and per-frame bookkeeping. A design that keeps charging a pinned chunk must say when that charge is released.
  - **Every discard and requeue site.** Discards: `CancelWrite`, the peer's STOP_SENDING (`cancelWrite` with `remote`), `CancelWriteAt`'s prefix plan, rejected early data, and closing and draining. Reset reservations: `releaseResetReservation`. A failed or abandoned path moves its unacknowledged data to a surviving path, keeping its charge (`evacuatePathTo`), so abandonment must requeue ranges, not release them.
  - **Bounded memory,** stated as a bound that covers the budget's ceiling (the window can shrink below what is already charged), a per-stream term, and the per-range sent records. Under selective loss a chunk can stay allocated for one unacknowledged range after its other bytes are acknowledged, so the design must compact, keep charging such chunks, or choose a granularity where neither is needed.
  - **Small writes and coalescing.** Measure today's charge per small write on a default public connection before setting the target. Small writes coalesce at two levels today:
    - **Staging:** writes under 32 KiB (`largeWrite`) made to one stream between two owner drains share that stream's staging buffer. `drainStream` commits it in a loop of `WriteStream` calls, each committing at most one frame of up to the payload limit, and at most 32 KiB per owner turn (`send_staging.go`, `streams.go`).
    - **The engine:** `extendQueuedStream` grows the stream's unsent frame at the tail of the application queue, when nothing was queued after it, it has no FIN, and the result fits in one portable payload (`streams.go`). It declines once the connection has a path engine, which a default public connection activates at confirmation (`networkOwner.activate`, whose conditions decide when it doesn't).
  - **When `Write` returns.** Today a small `Write` returns after staging, and blocks when staging is full or while the stream's write gate is held (`send_staging.go`, `streamGate` in `stream.go`). Phase 3 keeps that or says what replaces it, since phases 1 and 2's numbers assume it.
  - **`TryWriteAll`'s contract.** The public method is in `stream.go`: it takes the write gate without waiting, commits (queues) staged bytes first, and returns `ErrWouldBlock` while any remain. The engine side is `TryWriteStreamAll` (`internal/transport/try_write.go`). Two properties its doc comment doesn't state must survive. The 64 KiB per-stream cap doesn't apply, so a larger slice is admitted whole. And admission needs room for all its frames under `maxQueuedFrames`, or an empty queue, after which its chunks skip the per-write bound (`admittedWhole`). HTTP/3 relies on whole-slice admission: `MessageWriter.TryWrite` sends a DATA header and its payload as one slice (`internal/http3conn/message_writer.go`), behind `RawStream.TryWriteAll`.
  - **Progress for credit-blocked tails.** Admission may be piecewise or FIFO, as today's staging queue is, so that a large tail isn't starved by small writers.
- **Reset:** a reset drops everything past the reliable size, releasing its charge.

**The change:**
- **`stream.Send` gets a mutex and the buffer,** as `stream.Receive` got a mutex in WAKEUPS phase B.
- **One copy:** `Write` appends directly to that buffer, the single copy. That removes staging, so `drainStream` and the per-commit item go too.
- **Built at packet time:** the packer takes frames from the streams with sendable data when it builds a packet, as `nextPacketOnPathSelection` takes queued items today.
- **The sent record:** each in-flight STREAM range is recorded against its packet as `(stream, offset, length, fin)`. ACK and loss then act on the stream's ranges rather than on items.

**Why it's the largest phase:** it replaces the item model that loss recovery, retransmission, priorities, path sharing and reinjection (`path_share.go`, `path_reinject.go`), partial reset and the reliable boundary all use for STREAM data. Control frames and DATAGRAMs keep the item model.

**Predicted effect:**
- **RPC:** about −5 k, **−2.5%**, from removing staging's second copy, the drain and the per-commit item.
- **Bulk:** no copy is removed, since large writes already copy once. The gain is the per-frame items and the commit work, which are a measured share of its send path. In the rung-1 profile, `enqueue`, `writeStream` and `newWriteEntry` allocate 88 MB of the 166 MB per Bulk run, and the commit path's own code (`writeStream`, `Send.WriteBuffer`, `reserveStreamItem`, `enqueue`) takes about 2% of its cycles before counting those allocations. Expect Bulk CPU per byte −2 to −4%. (Whole-process cycles, at rung 1. The 2026-12-20 re-evaluation measures the same path as a share of the sending owner's time, 24% with allocations and everything `writeStream` calls, and replaces this prediction.)

**What this phase does not claim:** that boxed frames are cache misses. The inline-frame experiment of 2026-12-14 removed one allocation per packet and measured no change. The gain claimed is fewer instructions and allocations, and each is measured.

### Phase 4: release

Releasing a stream once both directions end costs 4.3 k per call, against quic-go's 2.0 k. Before designing anything, phase 4 profiles release on its own: `ReleaseStream`, `autoReleaseStream`, and the credit and map work they do. Its prediction comes from that profile.

## Phases

| Phase | Delivers | Verified by |
|---|---|---|
| 1 (delivered, #179) | Conditional deadline wrapper, with `set` waking `ready`; one wait channel, with `Conn.Close` stopping receive state through `Receive.Stop`; an atomic flag for nudges. The read notes' map (`readsSet`) wasn't replaced in #179 and remains a candidate | **Existing suites** under `-race`, unsharded and sharded: receive, deadlines, partial reset delivery, 0-RTT rejection, connection close during a blocked `Read`, interop. **New tests:** a deadline set on a stream that never had one wakes a waiting `Read`, which returns `os.ErrDeadlineExceeded`; a deadline set between `ReadWait`'s return and the wait still wakes the reader; a `Read` blocked when the endpoint shuts down or the connection fails returns the terminal error on an incomplete stream, reads a complete one to EOF, and keeps a completed partial reset's outcome; a `Read` blocked when early data is rejected, attach fails or `CancelRead` is called fails with the cancellation error even with complete data buffered; repeated nudges and notes from many goroutines list the connection and stream once and lose no drain. **Measures:** instructions per call, then the scoreboard. |
| 2 | Bounded accept queue of prepared streams, accepted on the owner's next turn after dequeue | **Accept suites**, stream-credit release, 0-RTT rejection, `TestMaxStreamIDDoesNotAllocatePrecedingStreams`. **New tests, as built (`accept_queue_test.go`):** a high stream ID prepares at most the bound; `AcceptStream` returns while the owner is held; a queued stream reset before dequeue returns no credit until taken, returns its credit once taken with nothing more from the application; a stream stopped before dequeue has its send context ended, and a write failing, when `AcceptStream` returns; streams taken just before a peer close stay readable and end with EOF, not the connection's error, and the engine keeps a prepared stream readable across a peer close (`TestPeerCloseRetainsPreparedRead`); a cancelled `ctx` and the connection's end each end a waiting `AcceptStream`. An empty queue waking its acceptor on arrival is covered by the existing suites. **Measures:** instructions and the scoreboard. |
| 3 | First its own design document, with a prototype of the send-buffer accounting tested against the checklist above. Then `stream.Send` with a mutex and a per-stream send buffer kept until acknowledged; one copy on `Write`; STREAM frames built at packet time; per-range sent records | **The full suites,** especially loss, retransmission (including a reinjected range acknowledged on one path and lost on the other), the send budget under loss, `TestStarvedStreamsDontBlockOthers` extended past the connection budget, tests for each checklist item, defined in phase 3's design document and written against the accounting prototype first, `TryWriteAll` with a slice above 64 KiB, the same packet number in flight on two paths, priorities, multipath sharing and reinjection, partial reset, reliable boundary, `WriteWithLimit`, `WaitAcknowledged`. **Measures:** allocations and instructions per call and per byte, every scoreboard row. |
| 4 | Release, from its own profile | **Release and credit suites.** **Measures:** instructions. |

**Success:** the stream API's share of the RPC gap, about 19 k instructions per call, falls to about 5 k. That would make photon's RPC instructions per call about 1.6× quic-go's, from 1.75×. On its own this doesn't reach parity. The other fronts are the owner's per-packet send and receive costs (+33 k), its loop (+11 k), the scheduler (+9 k), and about 9 k elsewhere.

## Phase 3, re-evaluated (2026-12-20)

**Verdict: phase 3 stays deferred.** On the measurements below it could give Bulk about 4–9% at most, likely less, for the largest change in this plan. A cheaper slice of the same saving comes first.

**What changed since it was set aside.** On 2026-12-18 phase 3 was set aside because Bulk was bound by the receiving owner. A prototype that day (the local branch `stream-api-phase3`, not merged) filled frame-sized blocks on the writer's goroutine and adopted them on the owner without a copy. It measured Bulk 2–5% slower and RPC flat over interleaved droplet rounds: the drain's per-block work ate the copy it saved. The receive-side changes since (#182–#192, recorded in [BULK_LINUX.md](BULK_LINUX.md)'s 2026-12-19 update) moved part of the bound to the sender. A causal probe adds 200 ns to each STREAM packet one owner handles, about 6% of a packet's time at 352 MB/s:
- on the receiving owner, Bulk falls 5.8%;
- on the sending owner, it falls 3.6%, about 60% of the receiver's figure, up from a quarter to a third of it before #188.

The sending owner is now on CPU 82% of a Bulk run, the receiving owner 70%.

**What phase 3 would take off the sending owner.** Committing the application's writes (`writeStream`) is 24% of the sending owner's time in a 60-round profile at #191:

| Part | Share of the sending owner | What phase 3 does with it |
|---|---|---|
| Queuing a send item (`enqueue`): the item's allocation, its split reservation, the path checks | about 12% | Removes it; ranges replace items. #192 has since removed one of the two path checks per frame |
| The copy into frame storage (`WriteBuffer`) | about 5% | Moves it to the writer's goroutine |
| Admission checks and the buffer pool | about 2.5% | Replaces them with the send buffer's own accounting |

Phase 3 also adds work: building STREAM frames at packet time, and recording ranges per packet.

**What has been measured of that.**
- **No copy on the owner** (scratch, frames aliasing the benchmark's constant payload): Bulk +2.1%, CPU per byte −2.0%. That's the ceiling of moving the copy.
- **No allocation per sent frame** (2026-12-14, the frame stored inline in the item): allocations −22%, Bulk +0.3%, CPU per byte unchanged.
- **One fewer path check per queued frame** (#192): Bulk CPU per byte −1.2%, throughput flat.
- **The writer's round trip:** in a scheduler trace, the server's writer goroutine is runnable 0.55 s of a 5-round Bulk run, against quic-go's 0.07 s, because each `Write` is an owner command. But the sending owner waits for data almost never in either implementation: 0.06 s against quic-go's 0.06 s. The round trip costs the writer scheduling delay (runnable time is waiting for a CPU, not using one), not the sender's throughput.

**The ceiling.** Removing 5% of the sending owner (the copy) gave 2.1%: about 0.4 of Bulk per unit of the sending owner's time, from a full-removal ceiling, so an upper bound for that cut. The probe gives about 0.6. If phase 3's net saving were 10–15% of the sending owner, after the work it adds, Bulk would gain about 4–9%. Moving the copy rather than removing it was estimated near +1% (BULK_LINUX.md), so the low end is likelier. The receiving owner, which sets the rate one for one, then caps any further gain. The 2026-12-18 prototype (`stream-api-phase3`, above) also showed that a redesign can lose to its own bookkeeping. Set against that, phase 3 touches loss recovery, retransmission, priorities, path sharing, reinjection and partial reset, with an accounting design that didn't converge on paper (the checklist above).

**The cheaper slice first.** Commit all of an owner turn's frames for one stream in one `writeStream` call. The stream lookup, the send and blocked checks, the payload limit, path selection, the reset reservation and admission would then run once per turn, not once per frame. A 2026-12-12 patch doing that (BULK_LINUX.md §1) gave 100 connections +4.8% and CPU −2.3%, while Bulk, then bound by the receiver, didn't move. It isn't in the tree; rebuilt on today's main, it measures how much per-frame commit overhead is worth now that the sender matters. Revisit phase 3 only if that slice, or a fresh profile, puts the remaining commit cost above about 5% of Bulk.

## Open questions

1. **Order.** Phase 1 is the largest share for the least risk, and phase 3 the largest change. The proposed order was 1, 2, 3, 4. Answered: phases 1 and 2 are delivered, and the 2026-12-20 re-evaluation defers phase 3 behind a cheaper multi-frame commit.
2. **Phase 3's sent record.** The STREAM ranges could be recorded per packet in the packet ledger (`recovery.Packet`), or in a side table keyed by path ID and packet number. Each path has its own packet-number space (`path_recovery.go`), so packet numbers alone collide across paths; a table per path would serve as well. The ledger keeps loss handling in one place, but makes every packet record larger. The side table keeps `recovery.Packet` at 144 bytes.
3. **Keeping staging as an option.** Staging lets a writer return without the engine's lock. With phase 3, `Write` contends with the owner's packer for the stream's mutex. quic-go accepts that contention. Should photon keep staging for streams with several writers?
