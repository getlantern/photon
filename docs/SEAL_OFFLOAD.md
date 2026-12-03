# Sealing on the socket writer: design

Status: adopted with the draft's BBR offload budget (#121); see "Results" and "With the offload budget". Written 2026-12-03. Builds on the socket writer of docs/PIPELINED_SENDS.md (#118).

## Problem

With the writer of #118, photon's Bulk reaches about 0.67× quic-go on a DigitalOcean c-4 at four Ps (283–292 MB/s against 429). The sending owner is still the limit, but now on CPU alone: its system calls have moved to the writer.

| Busy share during the transfer, four Ps | running | in syscalls | waiting on a mutex |
|---|---|---|---|
| sending owner | **0.96** | 0.00 | 0.00 |
| receiving owner | 0.77 | 0.06 | 0.01 |
| socket writer | 0.02 | 0.27 | 0.00 |

A CPU profile with each owner labelled splits the sending owner's 7.1 s (of a 7.1 s run) as follows:

| Share of the sending owner | What |
|---|---|
| 44% | building packets (`sendBatch` → `nextFastBatchPacket`) |
| 20% | handling received datagrams, nearly all ACKs |
| 19% | applications' large writes, run as parked commands |
| 8% | choosing what to send (`nextDatagramInto`) |

Within packet building, the one large cost is sealing. AES-GCM's assembly (`gcmAesEnc`) alone is 0.83 s, 12% of the owner, and with header protection and `sealWith`'s setup about 14%. The rest of building is a long tail, which #109 (the batch fast path) has already worked through.

quic-go seals on its connection's goroutine too. But its `Conn.run` does less besides (0.88 busy at 429 MB/s, against photon's 0.96 at 290), so photon needs to take more off its owner than quic-go does.

## Idea

Only the owner can decide what a packet holds. Its packet number, frames, size and key phase all depend on recovery, congestion and stream state that the owner alone may touch. But once those are decided, sealing is a pure function of four things:
- the packet's bytes;
- its packet number;
- its path ID, which enters the nonce under multipath;
- the keys.

`packet.Keys` is immutable after it's made: a key update makes new `Keys` (`Keys.Next`), and `Keys` holds no mutable scratch, by design. So a packet built by the owner can be sealed later, on another goroutine, with the `Keys` it was built for.

The writer already holds every batch it's given until it writes it. It can seal the batch first.

## Design

### The owner builds plaintext

**The first packet stays sealed.** A batch starts from a packet the owner has already built and sealed: `nextDatagramInto` produces it before `sendBatch`, which copies it into segment zero (`extendBatch`). It keeps that seal and gets no job. Deferral applies to the packets `extendBatch` adds after it, which are nearly all of a bulk batch's packets.

For those further packets of a batch bound for the writer, the owner builds each packet as now: the header with its truncated packet number, the payload, and any padding. But it lays them out in the batch buffer as plaintext, leaving room for the 16-byte AEAD tag after each payload. It skips the AEAD and header protection, and records a **seal job** for each packet:

| Field | Purpose |
|---|---|
| offset, header length, payload length | where the packet is in the batch buffer |
| packet number, path ID | the nonce |
| `*packet.Keys` | the keys the header's key phase names |

**Both send paths.** Batches are built on the base path (`batchPath` selects path zero of a base-only connection) and on the path engine's path zero, and both defer. The base path seals in `nextBaseDatagram` (`SealIntoScratch`), and the path engine in `nextPacketOnPathSelection` (`SealPathIntoScratch`). A base-path job carries no path ID, so its nonce is the plain packet-number nonce. The differential test covers both.

**Each job carries its own lengths.** A batch's datagrams are its segment size, except the last, which `extendBatch` may append shorter (`TestBatchKeys` checks that case). So the payload/tag boundary is always the job's own lengths, never one derived from the segment size. Each packet's sealed size is its header plus payload plus 16. That size is known before sealing, so everything the owner does with it can stay where it is:
- the amplification budget (`budget.Sent`);
- `recordSent` and the bytes in flight;
- the pacer;
- `c.sealed`, the confidentiality limit's count.

Nothing the owner does after building reads the sealed bytes. Retransmissions rebuild from frames, never from a sent datagram (`NextDatagram`'s "returned packets must never be edited or resealed").

### The writer seals, then writes

Before writing an entry, the writer runs its seal jobs in order. Each job:
1. seals the payload in place: Go's `cipher.AEAD.Seal` reuses the plaintext's storage when the output aliases it exactly, and the room left for the tag makes that possible;
2. applies header protection, sampled from the ciphertext as now.

Then it writes the batch as today.

**Scratch.** The writer owns its own `packet.Scratch`, because the owner's `c.protection` stays the owner's.

**Concurrency.** `Keys` is safe to use from two goroutines at once:
- its AEAD (Go's GCM, or ChaCha20-Poly1305) and its header-protection cipher keep no per-call state;
- the owner keeps sealing inline packets with the same `Keys` while the writer seals queued ones.

A test runs both at once under `-race`.

### When the owner seals anyway

Deferral applies only where the writer is guaranteed to take the batch. Everything else is sealed on the owner, as now:
- **Packets written inline:** single packets, probes, path validation, migration and close packets.
- **A batch that ends up inline.** The decision to queue is made after building (`sendBatch`: more to send, writer not full). So the owner decides to defer before it opens a batch, by the same test as `sendBatch` uses. If the batch then goes inline after all, the owner runs its seal jobs itself before writing. That's the same work, done in the same place as today.
- **The synchronous error paths.** `writeBatch`'s rollbacks run on bytes the owner sealed, as now.

### Keys and key updates

A seal job holds a pointer to its `Keys`, so the keys stay alive until the job runs, whatever the connection's key schedule does meanwhile.
- **A key update** between building and sealing changes nothing: the packet's header already carries the old phase, and it's sealed with the old keys, as it would have been inline.
- **Discarding old keys** (three PTOs after an update) only stops the owner using them for new packets and for opening. A packet built before the discard is still sealed with the keys its header names.

**The confidentiality limit.** It counts packets as they're built, so it is never exceeded by deferral.

### Failures

Sealing can fail only on malformed input: a header too short for its sample, or a packet number that doesn't match its header. The owner validates the same conditions as it builds, so the writer's failure is a bug, not a path condition. The writer posts it as a write error. The owner then removes the connection, as it does for any other write error. A test asserts the owner's checks and `sealWith`'s agree.

## Expected effect

The sending owner sheds about 14%: the AES-GCM assembly plus its setup and header protection. The writer gains the same, rising from about 27% to about 41%.

If the sending owner were still the limit, Bulk could rise by up to 1/0.86, about 16%. But the receiving owner, at 0.83 running and in syscalls (0.89 with time waiting for a P), would likely become the limit first. So the gain is more likely 5–10%, and the next work would be on the receive side.

## Validation

1. **Correctness.**
   - A differential test builds the same batch both ways, sealed on the owner and deferred to the writer, and requires the datagrams to be byte-identical. It covers:
     - the first segment, sealed once on the owner;
     - a shorter final datagram;
     - a one-packet batch that falls back to inline;
     - the base path and the path engine, multipath path IDs, both AEADs, and padding;
     - a key update between building and sealing.
   - The writer and inline sealing run concurrently on shared `Keys` under `-race`.
   - The suites pass on Linux under `-race`, where batches reach the writer.
2. **Throughput.**
   - The droplet scoreboard, five interleaved rounds, as photon's ratio to quic-go on the same droplet.
   - A labelled profile, to confirm what left the owner.
   - Two WAN benchmarks in Linux, photon-bbr only, to check pacing and the bandwidth estimate don't move: all of `BenchmarkPathShapes` (shallow queues and rate steps), and the 0% and 1% loss cells of `BenchmarkLossMatrix` at 50 and 150 ms. These are the cells #118 was checked on.
3. **Dropped** if Bulk doesn't move beyond the droplet's noise. The profile will then show which goroutine took over the limit.

## Alternatives considered

- **Parallel sealing on helper goroutines.** It would spread sealing across cores more evenly. But it adds a hand-off per batch and ordering on top of the writer's, and the writer already has spare time (0.27 busy).
- **Sealing on the application's goroutine,** as part of a write. Packets don't exist yet when an application writes: what a packet carries is decided by the owner.
- **Moving applications' large writes off the owner** (19%). The copy into the send buffer, about 6% of the owner, could move to the writing goroutine, as quic-go does. The frame accounting can't move. It's a separate, smaller change.
- **Opening on the reader** (the receive side's AEAD). Decoding a packet number needs the largest number received in its space, which is owner state. It's left until the receive side is the limit.

## Open questions

1. **Single packets.** Single packets queued behind a connection's batches could be deferred too. They're a small share of Bulk's bytes: measure first.
2. **ChaCha20-Poly1305.** Its header protection makes a cipher per packet (`maskInto`). That cost moves to the writer too, which helps more there.

## Results (2026-12-03)

**Prototype.** Branch `seal-offload` follows the design above:
- `sealOrDefer` at both seal sites, with `Keys.CheckSeal` making the seal's checks as the packet is built;
- jobs placed by `extendBatchJobs`;
- the writer's `sealJobs`, and an inline seal when a batch is written directly after all.

`TestDeferredSealsMatchInline` builds the same batch both ways, on the base path and the path engine, with and without a short last datagram. It feeds every segment to the peer and requires the same stream bytes from both. Making `sealJobs` a no-op fails it. The suites pass on macOS and, with `-race`, on Linux.

**Sealing left the owner.** A trace at four Ps shows the shift:

| Busy, four Ps | `main` | prototype |
|---|---|---|
| sending owner, running | 0.94 | **0.80** |
| socket writer, running | 0.02 | 0.17 |

**Throughput didn't follow.** DigitalOcean c-4, Bulk at `-benchtime 30x`, three interleaved rounds, medians:

| | `main` | prototype | quic-go |
|---|---|---|---|
| two Ps | 301 MB/s | 286 MB/s (−5%) | 365 MB/s |
| four Ps | 275 MB/s | 276 MB/s (+0.3%) | 425 MB/s |

A five-round scoreboard had put Bulk at +6%, but with its rounds overlapping (264–318 against 252–296). The longer runs show that was noise.

**Why.** With sealing off the owner, no goroutine is saturated: the sending owner is 0.83 busy and the receiving owner 0.86. So the limit is no longer one goroutine's CPU. The likeliest cause is the one the path sender's stop counters showed before the writer (docs/HANDOFFS.md, "Results and findings"): BBR holds the window near its bandwidth-delay estimate over a round trip that runs through every hand-off, and sealing on the writer makes that round trip a little longer. At two Ps the writer's extra work also competes with the two owners for the two Ps, which is the −5%.

**Decision, then.** By the validation rule above, it wasn't adopted on its own. That left the question of what bounds the window's round trip now that no stage is saturated. The next section answers it.

## With the offload budget (2026-12-03)

**The limit.** The path sender's stop counters then showed it. On `main` with BBR, most stops are congestion-window stops, with the smoothed RTT about five times the minimum. BBR's window, sized from the minimum RTT, was counting packets still inside the host as in flight.

With NewReno's larger window instead, this prototype made both owners saturate (0.96 and 0.94 busy), and Bulk rose 17%. The headroom it freed was there, but BBR's window couldn't use it.

**The budget.** #121 gives BBR the draft's offload budget of three send quanta, for what the host holds before sending; photon had one. Nine quanta were tried first, one per batch the writer can hold. On loopback that floor outgrew a receive buffer capped at the system maximum, and burst losses followed.

**Results.** On a c-4, four Ps, 30x, three interleaved rounds, medians, BBR:

| | Bulk | ratio to quic-go (421 MB/s) | rounds |
|---|---|---|---|
| `main` | 251 MB/s | 0.60× | 247–260 |
| the offload budget alone (#121) | 276 MB/s | 0.65× | 275–281 |
| **the budget and sealing on the writer** | **297 MB/s** | **0.71×** | 297–304 |

None of the ranges overlap. Sealing on the writer adds about 8% once the window lets it, so it's adopted.
