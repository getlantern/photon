# Fewer wakeups per call

Status: proposal. It follows docs/ASYNC_WRITES.md, and it replaces that plan's phase 2 (several frames per packet), which measurement showed has little to merge.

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

Photon is already cheaper in one place: it sends inline on the owner, with no sender goroutine, which saves the handoff quic-go makes per packet sent. Staged writes now cost one nudge, as quic-go's do.

## Design

The direction mirrors asynchronous writes: application goroutines do their own work against state the owner publishes, and the owner wakes a goroutine only when that goroutine has something to do.

### Phase A: waits that complete on the owner

A command that can't complete yet (`WaitConn` returning not ready) now parks on the owner instead of returning to its goroutine:

- **Parked commands.** The owner keeps a not-ready command, keyed by what it waits on: a stream, the connection's accept queue, or the connection as a whole for the waits that have no narrower key. It re-runs the command when that key sees activity, and replies once the command completes. The woken goroutine gets its result with no resubmit. That saves 2 handoffs on every wake with a cause.
- **Keys by purpose.** The engine already knows what an event touched: a stream's data, credit or terminal state; a newly acceptable stream; connection-wide state. Events re-run only the commands keyed to what they touched. A packet carrying data for stream 4 re-runs a Read parked on stream 4, not an AcceptStream. That removes the spurious accept cycles.
- **Cancellation without loss.** A parked command's goroutine may give up: its context ends, or its deadline passes. A command such as Read consumes data when it runs, so a give-up must never race a completion whose result nobody receives. Each parked command has an atomic state:
  - **Parked to running.** The owner moves a command from parked to running with a compare-and-swap before each attempt.
  - **Running to done or parked.** An attempt that completes moves the command to done and replies. An attempt that isn't ready yet moves it back to parked, unless the goroutine asked to cancel during the attempt (below).
  - **Parked to abandoned.** A goroutine that gives up moves the command from parked to abandoned with a compare-and-swap and returns its context's error at once. The owner drops abandoned commands unrun.
  - **Cancelling during an attempt.** If the goroutine finds the command running, it sets a cancel-requested flag and waits for the attempt to finish, which is one bounded owner step. An attempt that completes replies with its result, and the goroutine returns that result even though its deadline has passed. An attempt that isn't ready sees the flag, moves the command to abandoned instead of parked, and replies with the cancellation.

  So whatever the timing, a Read whose deadline fires as data arrives returns either the data or the timeout, never neither. And a command found not ready can always still be cancelled. Phase A tests the sequence activity, still not ready, then deadline.
- **What stays the same.** Commands that are ready at once still cost one round trip (submit and reply). Phase B removes that for Read. The waits that use `WaitConn` today (Read, Peek, accept, open, `WaitAcknowledged`, `TryWriteAll`'s callers, the write paths that wait on the owner) all move to parked commands.

Expected effect on the RPC call: about 6–10 fewer handoffs (no resubmits, no spurious accept cycles).

### Phase B: asynchronous reads

`Read` copies out of a per-stream read buffer without the owner, as quic-go's does:

- **The read buffer.** The owner moves contiguous received bytes from the engine's reassembly into the stream's read buffer, an ordered list of owned slices handed over without a copy. It publishes the stream's terminal state there too: FIN with final size, reset, reliable-reset delivery limit, cancellation and the connection's end. A mutex on the stream guards the buffer. Flow control already bounds it (the bytes the peer may send), so it needs no cap of its own.
- **Reading.** `Read` and `Peek` take the stream's mutex and check whether they're ready.
  - **`Read`** is ready once any byte is buffered, or a terminal state is. It copies what's there and returns, as today.
  - **`Peek`** keeps its contract: it's ready only once `len(p)` bytes are buffered, or a terminal state ends the stream sooner. In that case it returns the shorter prefix with the terminal error. Until then it changes nothing, including its destination buffer, as `TestPublicPeekPreservesCredit` requires.

  A caller that isn't ready parks on the stream's own channel. The owner closes it only when it adds bytes or a terminal state, so a wake costs one handoff, as in quic-go.
- **Credit.** Consuming bytes must eventually grant the peer more credit. The engine checks two scopes independently (`internal/transport/streams.go`): each stream's window (`MAX_STREAM_DATA`) and the connection's (`MAX_DATA`). `Read` therefore keeps two unreported totals:
  - **Per stream:** a counter on the stream.
  - **Per connection:** an atomic counter shared by the connection's streams. Each `Read` adds to it with an atomic add, so concurrent streams can't lose each other's updates.

  `Read` nudges the owner when either total crosses the threshold the engine uses for that scope. So streams that each stay below their own threshold still trigger a `MAX_DATA` once their combined reads reach the connection's. On the nudge, the owner swaps both totals to zero, accounts for the consumption, and queues whichever updates are due. Most Reads cost no handoff at all. `Peek` consumes nothing. Phase B tests several sub-threshold streams whose combined reads must produce a `MAX_DATA`.
- **Draining.** Release requires that the application has consumed the whole stream (`receive.Drained()`, `internal/transport/stream_release.go`), not merely that the owner has moved the bytes out of reassembly. A short stream ending in FIN can be read completely without crossing either threshold. So the `Read` that consumes the last byte before a terminal state also nudges the owner and flushes both totals. The owner then marks the stream drained, and release and auto-release proceed as today. A stream released with bytes still unread frees them, and they count as consumed.
- **What stays on the owner:** `CancelRead`, `ReleaseStreamCredit`, the final-size callback (delivered as today), and auto-release once both directions complete. Release must also free bytes still buffered.

Expected effect: about 6–8 fewer handoffs per RPC call (the client's Read, the server's two Reads).

### Phase C: accept without a round trip

The owner publishes each stream that becomes acceptable, with its handle already built on the owner, to a per-connection accept queue: a mutex-guarded list plus one wake channel. `AcceptStream` and `AcceptUniStream` take from it directly, and park on its channel only when it's empty. The rules for stream-credit release and 0-RTT rejection stay on the owner, which builds the handle before publishing it.

Expected effect: about 3 fewer handoffs per accepted stream.

### Later: open without a round trip

`OpenStreamSync` could take a stream ID the owner has pre-authorised (published as an atomic count of openable IDs) and materialise the stream on the owner's next turn. It saves 2 handoffs per opened stream. It touches stream-limit and 0-RTT rules, so it waits for A–C and fresh measurements.

## Phases

| Phase | Delivers | Verified by |
|---|---|---|
| A | Parked commands keyed by purpose; cancellation by compare-and-swap | Existing suites under `-race`, unsharded and sharded. New tests: a deadline racing a completion loses nothing; activity, still not ready, then deadline cancels; a cancel during an attempt that completes returns the result; a waiter keyed to one stream isn't woken by another's events; accept isn't woken by Reads. Trace handoffs per RPC call, and the scoreboard. |
| B | Read buffer, Read and Peek without the owner, credit by threshold | Existing receive suites (Peek, partial reset delivery, final size, release, credit release, 0-RTT rejection) and interop. New tests: credit updates at each scope's threshold, including several sub-threshold streams that together owe a `MAX_DATA`; Peek waits for its full length and grants nothing; a short FIN stream read to the end releases without crossing a threshold; release frees buffered bytes; a reset or reliable reset is reported after exactly the right prefix. Trace and scoreboard. |
| C | Accept queue | Accept suites, stream-credit release, 0-RTT rejection. Trace and scoreboard. |

**Success.** About 10–12 handoffs per RPC call, against quic-go's 8 and photon's 23–26 today, and RPC CPU per call within 1.3× of quic-go's. No row of the scoreboard gets worse.

## Open questions

1. **Order.** Phase A is broad but contained: every wait benefits, and the engine doesn't change. Phase B is the largest single cut for request/response traffic, but it changes the receive path and its credit accounting. This proposal does A first, because B's own waits then build on parked commands.
2. **The read buffer's form.** It could hand over owned slices without a copy (proposed), or copy into a per-stream ring. Handing over slices keeps memory where it is today. A ring would bound fragmentation but add a copy per byte received.
3. **The credit thresholds.** Reuse the engine's window-update rule for both scopes (proposed), or report every Read's consumption. Reporting every Read would bring back a handoff per Read.
