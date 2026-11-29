# Asynchronous stream writes and multi-frame packets: design

Status: proposal, for review before code. Written 2026-11-29.

## Problem

On the scoreboard's RPC row (`docs/benchmarks/SCOREBOARD.md`: one stream per call, a 16-byte header and a 1 KiB request each way), photon uses about 270 µs of CPU per call where quic-go uses about 90 µs. photon also takes about 270 allocations per call against quic-go's 90. Profiles of both, normalised per call, show where the difference is:

| Per RPC | photon | quic-go |
|---|---|---|
| Time in `sendmsg` | ~95 µs | ~39 µs |
| Scheduler time: parking and waking goroutines (`findRunnable`, `pthread_cond_*`) | ~156 µs | ~32 µs |
| Datagrams client → server | 4.0 | 2.0 |
| Datagrams server → client | 4.0 | 2.0 |
| Bytes on the wire per call (both directions) | ~2,400 | ~2,170 |

photon's own code barely appears in the profile. It sends the same bytes in twice as many datagrams, and it hands control between goroutines about five times as often. A relay counting datagrams shows what each one carries:

```
photon, per RPC:  > 41 ACK   > 61 header (16 B)   > 1059 body (1024 B)   > 35 FIN
                  < 44 ACK   < 39 ACK + control   < 1058 response        < 35 FIN
quic-go, per RPC: > 29 ACK   > 1066 header + body + FIN
                  < 30 ACK   < 1046 response + FIN
```

Two design choices produce this, and they compound.

1. **Writes are synchronous round trips to the owner.** `SendStream.Write` and `Close` each run a `WaitConn` command on the connection's owner goroutine. The owner commits the bytes to the engine, replies, and sends at the top of its next loop iteration. That send happens before the caller's next `Write` or `Close` can arrive, so a header, a body and a FIN written in quick succession leave as three packets. Each call also costs two goroutine switches: a park for the reply and a wake for it. `Read` works the same way.
2. **The engine puts one frame in each packet.** `Conn.NextDatagram` takes one queued item, or an ACK, per packet and bundles at most an ACK with it (`bundleACK`). The sent-packet ledger maps each packet number to one item (`numberSpace.sent`). Separate items never share a packet, even when they would fit, so control frames and ACKs that miss a data packet go out alone.

An experiment confirmed both causes. Holding the owner's send pass for 20–200 µs after a write, so the following write and the FIN arrive first, still sent three packets, because the engine packs one item per packet. Adding a tail extension (below) brought the client down to 2 packets per call, like quic-go. But latency rose from 160 to 190–255 µs per call, because every write now waits out the window. A timer can't be the answer: a write has to be able to return before the owner sends.

## Design

### Phase 1: asynchronous writes

`Write` copies into a per-stream **staging buffer** and returns, without waiting for the owner. The owner moves staged bytes into the engine when it next runs. When the application writes faster than the owner runs, its writes pile up in staging and leave together. The batching comes from the scheduler, with no timer.

quic-go is close to this (`SendStream.write` in the pinned version). A write that fits its pending STREAM frame (`nextFrame`, at most a packet's payload) is copied into that frame, and `Write` returns at once. A larger write returns once all but about a packet's worth has been packed. Its sender goroutine then sends what is waiting. Consecutive small writes and a FIN therefore grow one frame, which is what tail extension does here. Staging allows more than quic-go: up to its cap, where quic-go returns only once the excess has been packed.

```
app goroutine                         owner goroutine (connection's shard)
─────────────                         ────────────────────────────────────
Write(p):  take the write gate          (deadline applies, as today)
           lock staging, append what fits,
           mark stream dirty, nudge ──►  wake: for each dirty stream,
           if p isn't all staged: wait       move staged bytes into the engine
           for room, then repeat
           return len(p), nil
Close():   take the write gate,            (WriteStream, tail extension, credit),
           set FIN requested,              stopping at a pending reliable boundary
           mark stream dirty, nudge,       then the usual send pass
           return nil
```

**Staging.** Each `SendStream` gets a staging area, guarded by a mutex: a list of pooled buffers, a byte count, a "FIN requested" flag, a pending reliable boundary and a "dirty" mark.

- **Capacity per stream and per connection.** Staging holds up to 64 KiB per stream (proposed). All of a connection's streams together hold at most 1 MiB (proposed). That count, and the connection's room channel, are guarded by one per-connection lock that every stream of the connection takes to stage or release bytes (see "Waking writers").
  - **Why the connection cap matters.** Today, bytes that flow control blocks stay in the caller's own buffer, because `Write` waits for them to be committed. With staging, the library holds them. Without the connection cap, a peer could open its full allowance of streams (100 by default), withhold credit, and pin 6.4 MiB per connection that `maxSendBytes` doesn't see.
  - **When either cap is reached,** a `Write` copies what fits, then waits for room.
- **Deadlines and backpressure.**
  - **Expired deadline.** A `Write` past its deadline returns `os.ErrDeadlineExceeded` without staging anything, unless sending has already ended (then it reports why), whether or not staging has room. That keeps today's contract.
  - **What the deadline covers.** Otherwise the deadline applies to the wait for room, and, as today, to the wait for the stream's write gate that serialises writers and `Close`.
  - **Empty writes** keep their exemption: they wait for nothing and report only why sending ended.
  - **The only place `Write` blocks.** Waiting for room is where backpressure from flow control, congestion control and the send queue reaches the application.
- **Flow control.** Bytes stay in staging while stream or connection credit blocks them, as they wait in quic-go's send buffer.
- **Large writes.** A write of 32 KiB or more (`largeWrite`) skips staging and commits directly, as before, behind anything already staged. Such a write fills whole packets on its own, so staging would only add a copy. Measured on the scoreboard's 100-connection row, staging every write raised allocation from about 1.4 to 2.0–2.3 bytes per byte sent, and CPU from 40 to 46–50 ns per byte. Committing large writes directly brought both back. Like quic-go's, a large write therefore returns once its bytes are committed, waiting for credit if it must.

**Nudging the owner.** Each `UDPServer` keeps a mutex-protected list of connections with dirty streams, and each connection keeps its dirty streams in the order they were marked.

- **What a `Write` does.** Under the stream's staging lock, `Write` appends what fits. If the stream isn't already marked dirty, it marks it and adds it (and its connection, if not already listed) to those lists. It then does a non-blocking send on a one-slot `nudge` channel. It nudges every time it stages bytes, and only then waits for room, if `p` didn't all fit. It captures the channels it will wait on in the same critical section that found it short of room. The stream's room channel is captured under its staging lock. The connection's room channel is captured under the connection's lock, together with the check of the connection cap (see "Waking writers"). It then releases the locks and waits. The owner can drain while the writer waits, because draining needs those locks. And a signal sent between the release and the wait isn't missed, because the captured channel is the one that signal closes. That order matters. A first write larger than the cap fills staging, and if it waited before nudging, the owner would never learn there was anything to drain, so the write would wait forever. The owner's run loop gains a `case <-s.nudge:` branch, which drains and then runs the usual send pass.
- **No lost wakeups.** The owner clears a stream's dirty mark under the same staging lock, before it reads the staged bytes. A `Write` that lands after the owner's read therefore finds the stream clean and marks and nudges it again. Bytes can't be stranded behind a mark the owner has already consumed.
- **No reply.** The writer never waits for a reply, so an uncontended `Write` costs one lock and at most one wakeup of the owner.
- **Sharding.** Sharded listeners are unaffected: the nudge goes to the connection's own `c.server`.

**Draining.** The owner takes dirty connections and their dirty streams in order. For each stream it commits staged bytes in order through the existing `WriteStream`, with tail extension. It stops at the first of:

1. **The pending reliable boundary** (see `SetReliableBoundary`). The owner commits exactly up to it, calls the engine's setter, and continues past it in the same turn if the budget allows. The boundary check comes before the empty check. A boundary at the very end of staging is reached by the same commit that empties staging, and it must be applied before the owner treats staging as empty and stops. Otherwise a later reliable reset could leave out the protected prefix.
2. **Staging is empty.** A requested FIN is then committed, with the last staged byte or alone.
3. **The turn's budget** is reached: 32 KiB from one stream, 256 KiB in all. That bounds a turn the way sends already are (64 datagrams per send pass, 32 KiB per write turn today).
4. **The engine reports `ErrWouldBlock`.** That happens when stream or connection credit, or send-queue room, has run out.

What happens to the stream next depends on why it stopped:

- **Budget.** A stream the budget cut short is still runnable. It stays marked dirty and listed, and the owner nudges itself, so it's served on the next turn, after packets, timers and commands have had theirs.
- **Blocked.** A stream stopped by `ErrWouldBlock` is **parked**: it's unmarked and unlisted, and doesn't trigger a self-nudge. Otherwise a peer withholding credit would make each nudge drain nothing and queue another, spinning the owner.
- **Re-checking parked streams.** Room in the send queue (`availableStreamBytes`) grows in more ways than any short list covers: ACKs, the owner's own sends, another stream's reset dropping its queued frames, a released reset reservation, a new multipath path. So parked streams aren't woken by a list of events. Whenever the owner records activity on a connection, the same point where today's keyed waiters are woken (`touchKeyed` and `connChanged` in the run loop), it re-marks that connection's parked streams. A parked stream with nothing changed then just parks again on the next turn: one cheap check per active connection per turn.
- **Waking writers.** Writers waiting for room wake through a per-stream channel and a per-connection one (for the connection cap), each closed and replaced whenever room appears.
  - **One lock for the connection cap.** It guards the count of staged bytes across the connection and the connection's room channel. Every change to that count takes it: staging, draining, and every release listed below, on whichever stream.
  - **Check and capture together.** A writer checks the connection cap and captures the room channel in one critical section under that lock.
  - **No missed release.** A release on another stream can't fall between a writer seeing the cap full and capturing the channel. Either the writer sees the room the release freed, or it holds the channel the release will close. Without that, stream B could see the cap full, stream A could release bytes and replace the channel, and B would then wait on the new channel with the release already gone: on an idle connection, indefinitely.
  - **Recheck after waking.** A writer that wakes rechecks the cap under the same lock before staging, since another writer may have taken the room first. Draining isn't the only way room appears. The owner also signals both channels whenever it releases staged bytes for any other reason: `CancelWrite` discarding staging, a reset or the peer's `STOP_SENDING`, 0-RTT rejection, and cleanup when a stream or the connection ends. Otherwise a writer on stream B waiting for the connection cap, with nothing of its own staged, would have no drain to wait for when stream A's cancellation freed the room. On an otherwise idle connection, it would wait for the connection's lifetime. A waiting writer also wakes when sending ends: `CancelWrite`, the peer's `STOP_SENDING`, a reset, 0-RTT rejection or the connection closing. It selects on the stream's send context as well as on those channels, rechecks the terminal error, and returns it. A writer blocked on full staging with no deadline therefore never outlives the stream.

**Tail extension.** When a commit finds the stream's last queued STREAM frame still unsent, still ending where the stream's output ends, and with room under one portable packet's payload, it grows that frame instead of queueing another. A FIN becomes that frame's FIN bit. Draining a header, a body and a FIN together then produces one frame and one packet.

- **What it changes:** the stream layer keeps no per-frame state. ACKs are counted per stream through `outstandingData`, which counts items, so a grown frame is still one item.
- **What it leaves alone:** the one-item-per-packet ledger.
- **Status:** prototyped (`Conn.extendQueuedStream`) and measured above.

**When errors surface.** This is the visible change, and it matches quic-go.

- **Before the owner has run, `Write` still sees every terminal error.** It reads the stream's send context (`sendEnded`) without the owner, so `Err0RTTRejected`, an earlier `CancelWrite`, a peer's `STOP_SENDING` the owner has already processed, and a closed connection all fail the call as they do today.
- **A `Write` after `Close` returns `ErrStreamClosed` at once.** `Close` takes the write gate and ends the send context before it returns, so a later `Write` sees the closed context. That `Write` also checks the FIN-requested flag under the staging lock. That makes the rule hold by the staging state alone, independent of how the context and the gate are ordered.
- **A failure after `Write` returned is reported on the next call.** Examples are a `STOP_SENDING` processed after the write, or the connection closing first. While sending is still open, that error comes from the next `Write` or `Close` and from the send context. The bytes that were in staging are discarded.
- **After `Close`, only `WaitAcknowledged` reports delivery failures, as today.** Once FIN has been requested, the send context has ended with `ErrStreamClosed`, and a repeated `Close` returns nil, so neither reports a failure that comes later, such as the peer's `STOP_SENDING` before every byte arrived. `TestReleaseAfterStopSendingFollowingFIN` pins this down. Callers that need to know the bytes arrived must keep using `WaitAcknowledged`.
- **A successful `Write` means only that the stream owns the bytes,** not that the engine has committed them. `WaitAcknowledged` remains the way to learn that the peer has them.

**Other `SendStream` methods.**

| Method | Behaviour |
|---|---|
| `Close` | Takes the stream's write gate first, as today, so it waits behind a `Write` still waiting for room and can't request FIN before that write has staged its last byte. The wait for the gate honours the write deadline (`TestWriteDeadlineBehindAcknowledgmentWait`). An expired deadline fails `Close` before it requests anything, unless sending already ended. Holding the gate, it requests FIN after staged bytes and marks the stream dirty and listed, then nudges the owner. It does this even when staging is empty. The owner may already have drained the last write and left the stream clean, and it drains only dirty streams, so an unmarked FIN would never be committed: the peer would never get end-of-stream, and `WaitAcknowledged` would never finish. Then `Close` ends the stream's send context with `ErrStreamClosed`, and returns. `Context()` therefore reports the close at once, as `TestPublicStreamContexts` requires, even while flow control holds staged bytes, which can be indefinitely. Today the engine's `WatchSendClose` ends the context only when the FIN is committed. Delivery state lives apart from the context: the owner still drains the staged bytes and the FIN, and `WaitAcknowledged` reports how that delivery ends. A repeated `Close` returns nil, after the same rejection check as today: if the server rejected early data after the first `Close`, a repeated `Close` returns `Err0RTTRejected`. |
| `CancelWrite` | When the peer doesn't support partial reset, it discards staging and resets at once, as today: the engine ignores reliable boundaries then and `CancelWriteReliable` falls back to an ordinary reset (`reliable_boundary.go`). The reset-pending path below applies only to peers that negotiated partial reset, so nothing ever waits for credit before an ordinary reset. Without a reliable boundary, it discards staging and resets as today, so the reset's final size covers only bytes the owner has committed. With a boundary that is fully committed, it first applies the pending boundary to the engine, on the owner and before anything else is committed, so committed output still ends at it. It then resets as today with `CancelWriteReliable`. That matters when a write drained before `SetReliableBoundary` was called. Staging was then empty when the boundary was recorded, and the owner may not have set the engine's boundary yet. `CancelWriteReliable` uses the engine's stored boundary, and with none it would send an ordinary reset, losing the prefix. With a boundary still partly in staging, it discards only the staged bytes past the boundary and clears the FIN request. It ends sending at once (later writes fail, and the send context ends with the cancellation) and returns. It puts the stream in a **reset pending** state on the owner. The owner keeps committing the staged prefix as credit allows. When the last byte under the boundary is committed, it raises the engine's boundary to it and issues `CancelWriteReliable`, whose `RESET_STREAM_AT` carries the boundary as its reliable size. The owner never waits: reset pending is a state that later turns finish. The engine's rule stays as it is: a reliable size may not exceed committed output (`reliable_boundary.go`). The reset just comes once that rule can hold. Should the connection close first, the reset is moot, and `WaitAcknowledged` reports the close. The peer's `STOP_SENDING` arriving while a reset is pending supersedes it, as `STOP_SENDING` does today: the owner abandons the reliable prefix, discards the rest of staging and sends an ordinary reset. It can't wait forever, though: see "The reset-pending timeout" below the table. |
| `WriteWithLimit` | Stays synchronous: its limiter runs per frame on the owner and decides the returned prefix. On the owner it first drains the stream's staging, and it commits new bytes only if that leaves staging empty. A drain can stop early, on the turn's budget, at a pending boundary's continuation, or for lack of credit, and committing `p` past staged bytes would reorder the stream. If staging remains, it returns to its caller's goroutine, waits for room (as `Write` does, under its deadline), and retries. |
| `TryWriteAll` | Stays synchronous, with today's meaning. On the owner, it first drains the stream's staging (stopping at a pending boundary as every drain does). Then, only if that leaves staging empty, it commits all of `p`, or nothing and `ErrWouldBlock`, against the engine's current credit and queue room. If staging remains, it returns `ErrWouldBlock` without committing anything, since committing `p` would put it ahead of earlier bytes. `ErrWouldBlock` keeps meaning "no credit or room now" (`stream_try_write_test.go`), not "staging is full", and a `p` larger than the staging cap is still accepted when credit allows. It isn't on the hot path the RPC measurements cover. |
| `WaitAcknowledged` | Waits until the stream's staging is empty, any requested FIN is committed, and then the engine reports every committed byte and that FIN acknowledged (`StreamAcknowledged`, as today). The engine's check alone covers only committed output, so it could report success while bytes or the FIN were still staged. Draining continues on the owner's turns as usual: the wait doesn't force a drain, and it isn't satisfied until the drain has finished. Terminal errors end the wait as today. |
| `SetReliableBoundary` | Records the end of staging as the stream's **pending boundary**, under the staging lock, without waiting for the owner. So it covers every byte a returned `Write` accepted. Only the latest pending boundary matters, because a later one covers an earlier one's prefix. The engine's own boundary (`Conn.SetReliableBoundary`) snapshots committed output, so the order of a drain matters. Every drain path, including `WriteWithLimit`'s and `WaitAcknowledged`'s, commits staged bytes only up to the pending boundary, then calls the engine's setter, and only then commits the bytes after it. Otherwise `Write(header); SetReliableBoundary(); Write(body)`, staged together, would make the body reliable too. Phase 1b tests that case. The two boundaries coincide whenever staging is empty. `CancelWrite` uses the pending boundary as above, so bytes under it that credit still holds in staging are not discarded, with two exceptions, both described under `CancelWrite`. If the peer withholds flow-control credit for 3 × PTO after `CancelWrite`, the uncommitted rest of the prefix is dropped, and the reset carries the committed offset as its reliable size. The peer's `STOP_SENDING` during a pending reset abandons the prefix, as today. |
| `SetPriority` | Unchanged: priorities apply when packets are built. |
| 0-RTT | Staged early data is dropped on rejection, which `Err0RTTRejected` already reports. |

**The reset-pending timeout.** The owner gives up on the rest of the prefix once the drain of that prefix has been blocked on flow-control credit for 3 × PTO in total since `CancelWrite`, the period RFC 9000 already uses for discarding a closing connection's state. That means stream credit (`MAX_STREAM_DATA`) or connection credit (`MAX_DATA`) the peer hasn't granted. The clock runs only while credit is what blocks the drain. Time spent waiting for local send-queue room doesn't count, so the sender's own queue pressure never truncates a prefix the peer has granted credit for. It discards the staged remainder of the prefix and sends `RESET_STREAM_AT` with the committed offset as the reliable size. A peer that withholds credit for that long loses the rest of the promised prefix. That may be a slow receiver that meant to read later, not only one that refuses the bytes. This is one of two exceptions to the reliable boundary's guarantee, and the price of bounding how long a cancelled stream can hold the connection's staging. The other is the peer's own `STOP_SENDING` arriving while the reset is pending, which abandons the prefix as `STOP_SENDING` does today (see `CancelWrite`). Until then, the staged prefix counts against the connection's cap. So the bound also limits how long reset-pending streams can crowd out other streams' writes, but only the time they spend blocked on the peer's credit. A prefix waiting on local send-queue room doesn't advance the clock. It holds its staging until that room appears, which the owner's own sends and the peer's ACKs bring, as for any other staged bytes.

**Its own owner wakeup.** A credit-blocked stream is parked and revisited only on connection activity, and on an idle connection with nothing in flight the recovery timer may be unarmed (`internal/recovery/timer.go`). Elapsed time checked only on later turns could then leave the prefix in staging until the idle timeout. Instead, each reset-pending stream accumulates its credit-blocked time, which pauses while queue room blocks it and is kept across the pause. While its clock runs, the stream's expiry (when that time reaches 3 × PTO) is one of the deadlines the owner's run loop already takes the earliest of before it sleeps. When the owner wakes for it, it handles the expiry even though the stream is parked.

**Memory.** Staging uses pooled 2 KiB buffers and costs nothing while it is empty. An idle stream holds no buffer, and per-connection idle memory is unchanged. What staging can hold is bounded per stream and per connection, as above.

### Phase 2: several frames per packet

Phase 1 merges one stream's writes. Phase 2 removes the one-frame limit itself. ACKs, flow-control updates, `MAX_STREAMS`, other streams' frames and DATAGRAMs then share packets when they fit, which benefits every workload with more than one thing to send.

- **Packing.** The packer keeps appending queued items while the packet has room. It respects pacing, congestion and the AEAD limits as now, and keeps priority order. It still bundles the ACK first.
- **Frames without a length.** Some frames are encoded without a length field and run to the end of the packet: DATAGRAM frames with `OmitLength` (`SendDatagram` queues them so, `datagrams.go`), and any STREAM frame encoded without its length. Anything appended after such a frame would be read as part of it. The packer therefore puts at most one length-omitting frame in a packet, and only as its last frame. Every earlier frame is encoded with an explicit length, and the packer rechecks the packet's capacity and the negotiated `max_datagram_frame_size` for the longer encoding.
- **The ledger.** It maps a packet number to the items it carried (`sent map[uint64][]*sendItem`, or a small inline array). Every consumer then handles a list: ACKs (`ackStreamFrame` and friends), loss and requeueing, `untracked`, path abandonment, the reset-return and forward-write machinery, and `reclaimSent`.
- **Multipath.** The multipath packer (`path_send.go`) gets the same change.

That breadth is why it's a separate phase. It touches recovery invariants that the existing loss, migration and multipath suites guard, so it lands after phase 1 with its own measurements.

### Later: asynchronous reads

`Read` is also a round trip to the owner. Once phase 1 has shown the pattern works, the receive side can follow quic-go: the owner delivers into a per-stream buffer and signals a waiting reader, and `Read` copies out without the owner. It's listed here because it accounts for part of the scheduler time above, but it isn't proposed yet.

## Phases

| Phase | Delivers | Verified by |
|---|---|---|
| 1a | Tail extension in the engine (`extendQueuedStream`) | Unit tests that extension happens only for the unsent tail frame of the same stream, never past the portable payload, never for split or multipath items, and with FIN and accounting (`outstandingData`, `queuedBytes`, reset reservations) correct. Loss and retransmission of an extended frame. |
| 1b-i | Staging, nudge and drain; `Write` and `Close` asynchronous (`TryWriteAll` stays synchronous); the other methods as in the table | Existing root, http3 and interop suites under `-race`, unsharded and sharded. New tests for:
| 1b-ii | Pending reliable boundaries over staged bytes, reset-pending `CancelWrite` with its 3 × PTO wakeup. Until it lands, a stream that calls `SetReliableBoundary` writes synchronously, and the boundary waits for what is already staged to be committed. | Partial-reset suites; the boundary, reset-pending and timeout tests listed for 1b |
  - deadlines on full staging;
  - errors after a returned `Write`;
  - `Write` after `Close`, and `Close` behind a waiting `Write`;
  - `CancelWrite` discarding staging, and reset-pending under a staged reliable boundary, including `STOP_SENDING` arriving meanwhile;
  - a reliable boundary between two staged writes;
  - ordering against `WriteWithLimit`;
  - `TryWriteAll` keeping its credit meaning;
  - `WaitAcknowledged` with bytes or a FIN still staged;
  - the per-connection staging cap with many credit-starved streams;
  - parked streams resuming after each kind of queue-room release;
  - 0-RTT rejection. Scoreboard RPC (datagrams per call, CPU, allocations) with no loss on bulk, handshake or idle rows. |
| 2 | Several frames per packet, in the main and multipath packers | Full suites, including loss, migration, multipath and partial-reset suites. Datagram and CPU counts on every scoreboard row. |

**Success.** The RPC row sends 2 datagrams each way per call. Its CPU per call comes within 1.5× of quic-go's, from about 3× today. The bulk, handshake and idle rows don't get worse.

## Open questions

1. **Staging caps: decided** (maintainer, 2026-11-29). 64 KiB per stream and 1 MiB per connection.
2. **API docs: decided** (maintainer, 2026-11-29). `Write`'s docs state the error timing: a returned `Write` means the stream owns the bytes. A failure after that is reported by the next `Write` or `Close`, or after `Close` by `WaitAcknowledged`, which is how to learn the peer has them. No new API.
3. **Order across streams: decided** (maintainer, 2026-11-29). Dirty streams drain in the order they were marked, and packet-level priority still applies when frames are sent.
4. **Starved reset-pending streams: decided** (maintainer, 2026-11-29). Option (a): a reset whose prefix drain has been blocked on the peer's flow-control credit for 3 × PTO gives up, and sends `RESET_STREAM_AT` with the committed offset, as described under `CancelWrite`. Local send-queue pressure doesn't count toward that time.
   - **Why it's needed.** Otherwise reset-pending prefixes, which count against the connection's staging cap, could fill it and block writes on unrelated streams that have credit, for as long as the peer withheld credit. Sixteen streams holding 64 KiB each fill a 1 MiB cap.
   - **What was rejected.** A separate quota for reset-pending bytes was not adopted.
