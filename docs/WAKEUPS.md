# Fewer wakeups per call

Status: phases A (#73) and B (#75) are done. Measurements after them (see [After phases A and B](#after-phases-a-and-b)) reorder what follows: phase C is now opening a stream without a round trip, and the accept queue moves to later. It follows docs/ASYNC_WRITES.md, and it replaces that plan's phase 2 (several frames per packet), which measurement showed has little to merge.

## Problem

Photon spends about 152 µs of CPU per RPC on the interop scoreboard, against quic-go's 91 (macOS M4 Pro, 20,000 calls, client and server in one process). The CPU profiles show where the difference goes:

| 20,000 calls | photon | quic-go |
|---|---|---|
| Syscalls (`syscall.rawsyscalln`) | 0.94 s | 0.89 s |
| Thread park and wake (`runtime.kevent`, `pthread_cond_wait`, `pthread_cond_signal`, `usleep`) | 1.66 s | 0.58 s |

Syscall time is about even. The whole gap is goroutines handing work to each other. Each handoff readies a goroutine (`goready`), which wakes a spinning thread (`wakep`, `pthread_cond_signal`). On darwin, that thread then calls `usleep(3)` to steal the woken goroutine from a running processor (`runqgrab`).

**Handoffs per call.** A runtime trace counts goroutine wakeups per call, attributed to the waker:

| Waker | photon | quic-go |
|---|---|---|
| The owner (`UDPServer.run`): command replies, waiter signals | 10.4 | |
| App goroutines submitting commands (`UDPServer.submit`) | 7.2 | |
| The owner closing waiter channels (`signal`) | 4.8 | |
| Socket reader to owner (`readSocket`) | 3.3 | 3.4 (`queuePacket`) |
| Staged writes (`Nudge`) | 1.9 | 2.0 (`scheduleSending`) |
| quic-go's sender goroutine (`sendQueue.Send`) | | 3.8 |
| Read and accept signals | | 2.0 (`signalRead`, `GetOrOpenStream`) |
| Netpoll and timers | 4.0 | 3.5 |
| **Total** | **31** | **14** |

**A trace of one call** (`BenchmarkScoreRPC`: the client opens a stream, writes a header and a body, closes, and reads the response to EOF; the server accepts, reads to EOF, writes, and closes) gives about 8 handoffs for quic-go. Photon takes about 23–26, and up to 40 depending on timing. The difference comes from four mechanisms:

1. **`Read` is a round trip to the owner.** Every `Read` submits a command and waits for the reply, which costs 2 handoffs. A `Read` that finds nothing parks on the connection's change channel, is woken, and resubmits. The server's two Reads and the client's one Read cost about 8–10 handoffs together. quic-go's `Read` copies from the stream's frame queue under the stream's mutex. Its run loop signals once, and only when a reader is waiting.
2. **Waiters wake per connection, not per purpose.** A waiter parks on one `connChanged` channel per connection. The owner closes it whenever anything happens on the connection: a packet, a send, a drain or a successful command. The server's `AcceptStream`, parked between calls, is woken by the Reads, the drain and the send of the call in flight. Each time it resubmits, finds nothing, and parks again, at 3 handoffs per cycle and typically 3–6 per call. quic-go signals per stream and per purpose (`readChan`, `writeChan`, `newStreamChan`), so nothing wakes without cause.
3. **A woken waiter retries through the command channel.** Even a wake with a cause costs two more handoffs: the resubmit, then the reply. quic-go's woken goroutine does the work itself.
4. **Stream open and accept are round trips.** `OpenStreamSync` costs 2 handoffs; in quic-go it takes a mutex. Accept costs 4 plus the re-parking above; in quic-go one channel send wakes the acceptor once per new stream.

Photon is already cheaper in one place: it sends inline on the owner, with no sender goroutine, which saves the handoff quic-go makes per packet sent. Staged writes now cost one nudge, as quic-go's do. (Checked on Linux 2026-12-22: sending single packets from a separate goroutine makes RPC about 15% slower. [RPC_LATENCY.md](RPC_LATENCY.md) has that and what sets RPC latency now.)

## Design

The direction mirrors asynchronous writes: application goroutines do their own work against state the owner publishes, and the owner wakes a goroutine only when that goroutine has something to do.

### Phase A: waits that complete on the owner

A command that can't complete yet (`WaitConn` returning not ready) now parks on the owner instead of returning to its goroutine:

- **Parked commands.** The owner keeps a not-ready command, keyed by what it waits on: a stream, the connection's accept queue, or the connection as a whole for the waits that have no narrower key. It re-runs the command when that key sees activity, and replies once the command completes. The woken goroutine gets its result with no resubmit. That saves 2 handoffs on every wake with a cause.
- **Keys by purpose.** The engine already knows what an event touched: a stream's data, credit or terminal state; a newly acceptable stream; connection-wide state. Events re-run only the commands keyed to what they touched. A packet carrying data for stream 4 re-runs a Read parked on stream 4, not an AcceptStream. That removes the spurious accept cycles.
- **Cancellation without loss.** A parked command's goroutine may give up: its context ends, or its deadline passes. A command such as Read consumes data when it runs, so a give-up must never race a completion whose result nobody receives. Each parked command has one atomic state word, and both sides change it only by compare-and-swap. There is no separate flag, so cancellation and re-parking always compete through the same word:
  - **The states:** parked, running, cancel-requested (running, with the goroutine waiting to cancel), done and abandoned.
  - **The owner** moves a command from parked to running before each attempt. When the attempt completes, it sets done and replies. When the attempt isn't ready, it moves the command from running back to parked. If that swap fails, the state can only be cancel-requested, so it sets abandoned and replies with the cancellation.
  - **A goroutine giving up** tries parked to abandoned. If that succeeds, it adds the command to the connection's abandoned list (a mutex-guarded list, like the nudge list), nudges the owner and returns its context's error at once. On its next turn the owner removes the listed commands from their keys, releasing what they hold, such as a Read's destination buffer. So an abandoned command doesn't wait for activity on its key, which an idle stream may never see. Timeouts are rare, so the nudge costs little. If the state is running, it tries running to cancel-requested. If that succeeds, it waits for the reply the owner owes: one bounded owner step that ends in done, with the result, which the goroutine returns although its deadline has passed, or in abandoned. If either swap fails because the state changed in between (the owner re-parked the command, or finished it), the goroutine reads the state again and repeats. Every step either ends the wait or follows a state change by the owner, so it never waits on an attempt that no longer exists.

  So whatever the timing, a Read whose deadline fires as data arrives returns either the data or the timeout, never neither, and a command found not ready can always still be cancelled. Phase A tests these interleavings deterministically, including activity, not ready, re-parked, then cancel with no further activity. It also tests that repeated timed-out Reads on an idle stream leave no commands retained.
- **What stays the same.** Commands that are ready at once still cost one round trip (submit and reply). Phase B removes that for Read. The waits that use `WaitConn` today (Read, Peek, accept, open, `WaitAcknowledged`, `TryWriteAll`'s callers, the write paths that wait on the owner) all move to parked commands.

Expected effect on the RPC call: about 6–10 fewer handoffs (no resubmits, no spurious accept cycles).

**Delivered** (`internal/transport/parked_commands.go`). Commands park per connection, as waits were keyed before, rather than per purpose. A parked command that isn't ready runs again on the owner without waking its goroutine, so a spurious re-run now costs owner CPU, not handoffs. That takes most of the benefit purpose keys were for. Phase B also takes the main parked waiter, Read, off the owner. Purpose keys stay available if a connection with many parked commands shows owner time in re-runs. Measured: 31 → 18 goroutine wakeups per RPC call (trace), and RPC CPU 155–159 → 127–138 µs per call.

### Phase B: asynchronous reads

`Read` copies out of a per-stream read buffer without the owner, as quic-go's does:

- **The read buffer.** The owner moves contiguous received bytes from the engine's reassembly into the stream's read buffer, an ordered list of owned slices handed over without a copy. It publishes the stream's terminal state there too: FIN with final size, reset, reliable-reset delivery limit, cancellation and the connection's end. A mutex on the stream guards the buffer. Flow control already bounds it (the bytes the peer may send), so it needs no cap of its own.
- **Reading.** `Read` and `Peek` take the stream's mutex and check whether they're ready.
  - **`Read`** is ready once any byte is buffered, or a terminal state is. It copies what's there and returns, as today.
  - **`Peek`** keeps its contract: it's ready only once `len(p)` bytes are buffered, or a terminal state ends the stream sooner. In that case it returns the shorter prefix with the terminal error. Until then it changes nothing, including its destination buffer, as `TestPublicPeekPreservesCredit` requires.

  A caller that isn't ready parks on the stream's own channel. The owner closes it only when it adds bytes or a terminal state, so a wake costs one handoff, as in quic-go.
- **Credit.** Consuming bytes must eventually grant the peer more credit. The engine checks two scopes independently (`internal/transport/streams.go`): each stream's window (`MAX_STREAM_DATA`) and the connection's (`MAX_DATA`). Each scope's update is due once consumption since the last advertised limit reaches that scope's threshold. The trigger must measure the same thing, so consumption reported early, for draining (below), can't make it forget progress already made.
  - **Monotonic counters.** For each scope, readers add what they consume to an atomic counter that only ever grows: the stream's own, and one shared by the connection's streams. Nothing ever resets or overwrites it, so no Read's consumption can be lost.
  - **Targets.** For each scope, the owner publishes an atomic target on the same monotonic scale: the counter value at which that scope's next update falls due. That is the consumption already accounted when the last limit was advertised, plus the engine's threshold. It derives each target from the engine's own state, so early accounting (draining, below) only brings work forward and never loses progress toward the next update. A scope gets a target only while an update can actually fall due. The engine stops issuing `MAX_STREAM_DATA` once a stream's final size is known (`updateReceiveCredit`, `internal/transport/streams.go`), so from then on the stream's target is disabled, set to the counter's maximum. That stream's reads still count toward the connection's target, and its drain is still reported.
  - **Reading.** After adding, a `Read` nudges the owner if the counter has reached its target, at either scope. Nudges are deduplicated, so the few Reads that land before the owner's turn add no handoffs.
  - **The owner**, on a nudge, reads both counters, accounts for the growth since its last reading, queues whichever updates are due, and publishes new targets. It then reads the counters again. It repeats only if they grew during that step and have passed the new targets, rather than waiting for a nudge that came before the target moved. Each repeat needs new consumption, which flow control bounds, so the recheck always ends. A counter left above a target that can't move, which disabling such targets already rules out, couldn't keep the owner looping. So a Read racing the publication is either counted in that step or triggers the next one, and the streams' combined reads still trigger a `MAX_DATA` once they reach the connection's threshold.

  Most Reads cost no handoff at all. `Peek` consumes nothing. Phase B tests several sub-threshold streams whose combined reads must produce a `MAX_DATA`, a draining report on one stream followed by reads on another that must still trigger the update, a Read landing between the owner's reading of the counters and its publication of new targets, and a FIN stream whose final size is known, read past its old target while its send side keeps it open: no further `MAX_STREAM_DATA`, no owner loop, and the connection's credit still advances.
- **Draining.** Release requires that the application has consumed the whole stream (`receive.Drained()`, `internal/transport/stream_release.go`), not merely that the owner has moved the bytes out of reassembly. Once the stream's terminal state is buffered, the first `Read` that finds nothing left before it, whether it consumed the last bytes or returned `(0, io.EOF)` on an empty or already-drained stream, marks the stream drained (once, by compare-and-swap) and nudges the owner. The owner accounts for the consumption, records the drain, and release and auto-release proceed as today. Release of a stream with bytes still unread frees them, and they count as consumed. Phase B tests an empty FIN stream, and a stream whose FIN arrives after its data was read.
- **What stays on the owner:** `CancelRead`, `ReleaseStreamCredit`, the final-size callback (delivered as today), and auto-release once both directions complete. Release must also free bytes still buffered.

Expected effect: about 6–8 fewer handoffs per RPC call (the client's Read, the server's two Reads).

**Delivered.** The read buffer is the engine's own receive ring (`internal/stream.Receive`), now guarded by a mutex inside `Receive`, rather than a second buffer of slices the owner hands over. The application reads it directly (`Receive.ReadWait`), with no copy beyond the one into the caller's buffer, and the engine's memory stays where it was (open question 2).
- **Counters.** The connection's consumption (`stream.Flow`) is the atomic monotonic counter; each stream's is its receive offset.
- **Targets.** The owner publishes the targets (`SetNudge`) from `updateReceiveCredit`, and disables a stream's once its final size is known.
- **The owner's side.** A reader that reaches a target, or first finds the stream drained, lists the stream (`Conn.NoteRead`) and nudges the owner. The owner then grows the windows, grants credit and releases the stream, as an owner-side read did (`processReads`, run with the drains).
- **After the connection ends.** Completed receive storage is released when the application reads it to the end (`CompleteRead`), including after the owner has stopped.

Measured: 18 → 13 goroutine wakeups per RPC call (quic-go: 14). RPC CPU per call fell from 132–136 to 120–129 µs, and allocations from 179 to 163 per call. Bulk and many-connections allocations fell by 10–16%.

### Phase C: open without a round trip

`OpenStream` and `OpenStreamSync` take the next stream ID themselves, within an allowance the owner publishes, and the owner creates the stream in the engine on its next turn.

- **Allowance.** For each direction, the owner publishes how many streams the application may open in all: the peer's stream limit once the handshake is complete, and none before that, after the connection ends, or ever on a connection whose early data was rejected. It republishes wherever the value can change: `MAX_STREAMS`, completion, rejection, and the connection's end.
- **Claim.** Under a per-connection mutex, an open checks the allowance, takes the next ID, builds the stream's handle (its contexts are the application's own) and, for a bidirectional stream, its receive state, lists it as pending, and nudges the owner. The owner publishes what that receive state needs (the connection's receive flow and the stream window) with the allowance. Taking the ID and listing the stream are one step under the mutex, so IDs are dense and the owner sees them in order.
- **No allowance.** An open beyond the allowance takes today's path. `OpenStream` asks the owner, which sends `STREAMS_BLOCKED` and returns `StreamLimitReachedError`; `OpenStreamSync` parks there until `MAX_STREAMS`. Under the same mutex, that path first creates any pending claims, whose IDs come before its own, then opens its stream and counts it, so it never overtakes or reuses a claimed ID.
- **Creation.** The owner creates pending streams in the engine, in order (each must get its claimed ID), registers their watchers, and marks the handles ready. It does that before it runs any command or wait keyed to the connection, so an engine operation such as `CancelRead` on a new stream always finds it. The drain does it too, before committing to a stream not yet created: a stream can be claimed, and have bytes staged, at any point in the owner's turn. A write staged before the owner's turn costs no extra nudge; one staged after it needs another drain, as any later write does.
- **Before it's ready.** Writes stage as usual. A Read waits on the stream's receive state, which the engine adopts when it creates the stream, so creation doesn't wake it: only data or an error does. (Waiting for creation first cost a wakeup per call: the reader woke at creation only to wait again for the peer.) Operations that need the engine (`CancelRead`, `CancelWrite`, priorities) go through the owner, which creates the stream first.
- **Failure.** If the owner can't create a claimed stream (the connection ended, say), the handle fails with that error, as a stream that failed just after opening would: its contexts end and its receive state is cancelled, which wakes its reads. A handle's contexts derive from the connection's, and a Read also watches the connection, so no operation waits on an owner that has stopped.
- **Rejected early data.** A client learns of the rejection before its handshake completes, and the allowance is never published on such a connection, so no claim exists when the engine resets its stream IDs for the next generation. Its opens, including those after `NextConnection`, stay on the owner's path, which handles the reset as today. That costs rejected connections the round trip, which is rare, and keeps the claim count from ever having to follow the engine's reset.

The stream-limit rules stay on the owner: claims never exceed the peer's limit, so creating a claimed stream never fails on limits.

Expected effect: 2 fewer handoffs per opened stream (the submit and the reply), both on the client's critical path.

### Later: accept without a round trip

`AcceptStream` and `AcceptUniStream` take a stream the owner has prepared, without a round trip, under two constraints from today's code:

- **Lazy IDs.** One frame with a high stream ID makes every lower ID acceptable, and incoming limits can reach 2^60. The engine keeps such ranges without allocating (`TestMaxStreamIDDoesNotAllocatePrecedingStreams`), and so must the queue. The owner keeps a small bounded queue of prepared streams, at most 16 for each direction, filled in ID order from the engine's acceptable range. It prepares more only as the application dequeues them.
- **Not accepted until dequeued.** A prepared stream is not yet accepted by the engine. It holds its stream-count credit, it isn't auto-released, and no replacement credit goes to the peer. A stream reset before acceptance stays in the engine's acceptable range, as today. So queued streams can't grow the queue or hand the peer credit the application never accepted.
- **Dequeue.** `AcceptStream` takes the first prepared stream under the queue's mutex, and parks on the queue's channel only when the queue is empty. As built (#181), the owner registers a stream's watchers when it prepares it, so the peer's events reach its contexts taken or not. The dequeue doesn't wake the owner, except for a stream whose receive side has already ended in a reset, which it wakes the owner for even if the application never reads it; on its next turn the owner accepts the stream in the engine, which makes it eligible for automatic release, and prepares the next. A taken stream is usable before that. docs/STREAM_API_COST.md, phase 2, gives what wakes the owner and what can run before it does.

The rules for stream-credit release and 0-RTT rejection stay on the owner.

Expected effect, revised after phases A and B: at most one handoff per accepted stream. Phase A already keeps a waiting `AcceptStream` parked on the owner, so an accept costs its submit and the reply that wakes it, and the reply can't be avoided (quic-go wakes its acceptor too). The submit happens as the server finishes its previous call, off the critical path of the next. So this waits for fresh measurements after phase C.

## After phases A and B

Measured on 2026-11-30 after #73–#78 (macOS M4 Pro, `BenchmarkScoreRPC`):

| Per RPC call | photon | quic-go |
|---|---|---|
| Goroutine wakeups (runtime trace, 2,000 calls) | 13.6 | 14.3 |
| CPU | 117–121 µs | 89–98 µs |
| Latency | 77–78 µs | 63–68 µs |
| Idle processors started | 7.6 | 6.8 |
| `sendmsg` / `recvmsg` syscalls | 4.0 / 7.7 | 4.0 / 7.2 |

Wakeups are at parity, and photon's own code costs about what quic-go's does. In CPU profiles of 80,000 calls each, the whole remaining difference (about 26 µs per call) is in the kernel and the scheduler: `sendmsg` (+0.62 s), `kevent` (+0.56 s), threads parking (+0.48 s) and waking (+0.26 s). Photon sends as many packets as quic-go (4.0 `sendmsg` per call each) and makes slightly more `recvmsg` calls (7.7 against 7.2), each about 0.7 µs against a send's 10 µs, and the per-packet ECN control message measures as free. Most of the difference is each `sendmsg` costing more.

The cause is the critical path's length. Each side sends an immediate ACK and then, once its application has reacted, the next data packet. On loopback that gap is usually 25–37 µs for photon and about 10 µs for quic-go. In a longer gap the peer's socket reader goes back to sleep before the data arrives, so more of photon's packets wake a reader parked in `kevent` (3.65 of 4 per call, against quic-go's 3.18), and the sender's `sendmsg` pays for that wake. On the client the gap holds the open: photon's `OpenStreamSync` is a round trip to the owner, two handoffs, where quic-go takes a mutex. Opening each call's stream during the previous call, which takes the open off the critical path, saves photon 12 µs of CPU and 5 µs of latency per call, and quic-go 1 µs of each. So opening without a round trip comes next, ahead of the accept queue, whose remaining handoff isn't on the critical path.

## Phases

| Phase | Delivers | Verified by |
|---|---|---|
| A | Parked commands keyed by purpose; cancellation through one atomic state | Existing suites under `-race`, unsharded and sharded. New tests, driving each interleaving deterministically: a deadline racing a completion loses nothing; activity, not ready, re-parked, then cancel with no further activity; a cancel during an attempt that completes returns the result; a cancel during an attempt that isn't ready returns the cancellation; repeated timeouts on an idle stream leave nothing retained; a waiter keyed to one stream isn't woken by another's events; accept isn't woken by Reads. Trace handoffs per RPC call, and the scoreboard. |
| B | Read buffer, Read and Peek without the owner, credit by monotonic counters and targets | Existing receive suites (Peek, partial reset delivery, final size, release, credit release, 0-RTT rejection) and interop. New tests: credit updates at each scope's threshold, including several sub-threshold streams that together owe a `MAX_DATA` and a draining report followed by reads elsewhere; a Read between the owner's reading of the counters and its new targets; a FIN stream read past its old stream target issues no `MAX_STREAM_DATA` and doesn't loop the owner; Peek waits for its full length and grants nothing; a short FIN stream, an empty FIN stream and a FIN after drained data each release; release frees buffered bytes; a reset or reliable reset is reported after exactly the right prefix. Trace and scoreboard. |
| C | Open within a published allowance; the owner creates claimed streams before keyed commands and in the drain | Open and stream-limit suites, `STREAMS_BLOCKED`, 0-RTT rejection, interop, under `-race`, unsharded and sharded. New tests: concurrent opens get dense IDs in the order the engine assigns them; an open at the limit falls back, parks, and completes on `MAX_STREAMS`; after a successful handshake opens claim without the owner, and a connection whose early data was rejected never publishes an allowance, so its opens, before and after `NextConnection`, take the owner's path; a claim racing the connection's end fails and doesn't hang; a Read before the owner's turn waits for it. Trace and scoreboard. |
| Later | Bounded accept queue of prepared streams, accepted on dequeue | Accept suites, stream-credit release, 0-RTT rejection, `TestMaxStreamIDDoesNotAllocatePrecedingStreams`. New tests: a high stream ID prepares at most the bound; a queued stream that's reset isn't released and returns no credit until dequeued. Trace and scoreboard. |

**Success.** As first proposed: about 10–12 handoffs per RPC call, against quic-go's 8 and photon's 23–26 before phase A, and RPC CPU per call within 1.3× of quic-go's. No row of the scoreboard gets worse.

## Open questions

1. **Order.** Phase A is broad but contained: every wait benefits, and the engine doesn't change. Phase B is the largest single cut for request/response traffic, but it changes the receive path and its credit accounting. This proposal does A first, because B's own waits then build on parked commands.
2. **The read buffer's form.** It could hand over owned slices without a copy (proposed), or copy into a per-stream ring. Handing over slices keeps memory where it is today. A ring would bound fragmentation but add a copy per byte received.
3. **The credit thresholds.** Reuse the engine's window-update rule for both scopes, as targets the owner publishes on monotonic counters (proposed), or report every Read's consumption. Reporting every Read would bring back a handoff per Read.
4. **The accept queue's bound.** 16 prepared streams per direction is proposed. A larger bound saves the owner turns when accept bursts arrive, at the cost of more handles prepared ahead.
