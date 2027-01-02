# What limits Bulk on Linux: an investigation

Status: measured 2026-12-12 against quic-go v0.65.0; the receive-side work that followed, through 2026-12-19, is in [Update 2026-12-19](#update-2026-12-19-what-moved-bulk). The A/Bs ran at `main` f25bcad, the scoreboard at ff3a98b; f25bcad adds only #170, which changes nothing without its build tag. The 2026-12-12 investigation proposed no fix. Its point is to record what was tested, how much each test could detect, and what the measurements leave standing, so the dead ends aren't walked again.

## Summary

On DigitalOcean droplets (4 or 8 dedicated vCPUs, Ubuntu 24.04, kernel 6.8), photon's Bulk throughput was about 0.70–0.73× quic-go's. On macOS it is ahead, at about 1.14×. After the work of 2026-12-18 and 19 (#182–#192, below), it is 0.85× on c-4.

No single cause was found on Linux:
- **No gain from cutting work:**
  - cutting the sending owner's work by up to about 6%;
  - adding that cut to the receiving owner's: no further gain;
  - swapping BBR for NewReno.
- **Not the cause:**
  - ACK frequency;
  - flow control;
  - packet batching;
  - competition for cores.
- **The one exception:** taking decryption off the receiving owner (open-on-reader) gave a small, consistent gain, about +5%.

What does hold, on every droplet and core count measured, is that **photon's throughput ratio is close to, though a little below, the inverse of its CPU-per-byte ratio**. photon uses 1.22–1.28× quic-go's CPU per byte (user and kernel), and its throughput ratio times that CPU ratio comes to 0.87–0.93. That is a correlation, not a demonstrated cause: no measurement isolated work whose removal raised throughput, apart from open-on-reader's +5%. Work off the critical path could also raise CPU per byte without lowering throughput.

One explanation that would fit: each packet passes through a chain of stages (sending owner, socket writer, kernel, socket reader, receiving owner, ACK). The stages run concurrently, so extra work costs throughput only where a stage or the ACK loop is the bottleneck, or where stages compete for cores. This is a hypothesis: no measurement here shows which, and c-8's ratio matching c-4's argues against plain core competition.

## Method

- **Bench:** Bulk from the scoreboard (`interop/scoreboard_benchmark_test.go`). One connection downloads 64 MiB: the server writes 64 KiB at a time, and the dialled client receives. Runs used `-test.benchtime 10x` or `30x` and `-test.cpu 4`. Binaries were cross-compiled from macOS (`CGO_ENABLED=0`); they run about 3% slower than a native build on the droplet. Both arms of every A/B were built the same way.
- **A/Bs:** five rounds, interleaved on one droplet, with the order alternated or rotated each round. Only ratios measured on the same droplet are compared: absolute MB/s varies by up to about 30% between droplets, and single rounds vary by about ±5%.
- **Goroutine split:** the `photonlabels` build tag (#170, [SCOREBOARD.md](benchmarks/SCOREBOARD.md#profiling-one-goroutine)) labels each owner, socket reader and socket writer, so a CPU profile splits by goroutine.
- **Stall accounting:** a scratch build, under a `photonsendstats` tag on a local branch that isn't meant to merge, recorded:
  - what holds the sender when its send loop finds nothing to send (window, pacer, writes queued, flow control), charged by time to each combination that holds;
  - BBR's model at those moments;
  - the depth of each owner's receive queue;
  - the socket reader's time in `recvmmsg`, and its time blocked on a full owner queue;
  - why each received packet was or wasn't acknowledged at once.
- **Outside the process:**
  - `/proc/net/udp`, sampled every 5 ms, for the kernel's socket queues;
  - `perf record -e cycles:k -a -g` for kernel time;
  - `tcpdump -i lo` for what crosses the loopback.

## Hypotheses, in the order tested

### 1. The sending owner's CPU per packet: no gain detected

The labelled profile puts the sending owner at about 3.2 µs of CPU per data packet. Its largest parts:

| Sending owner's work | µs per packet |
|---|---|
| Building and batching packets | ~1.1 |
| Committing the application's writes (`writeStream`: one frame per call, so a 64 KiB write is about 48 calls) | ~0.68 |
| ACK processing | ~0.58 |
| Routing | ~0.4 |
| Other | ~0.4 |

Two cuts were tried, each with a five-round A/B:

| Change | Sending owner's work removed | Bulk | 100 connections |
|---|---|---|---|
| Caching the path's current peer CID for the per-packet path gates | small (the gates' map lookups) | −1.2% | +1.5% |
| `writeStream` committing several frames per call, reusing its path and limit checks | about 0.2 µs, ~6% | −0.3% (rounds −1.3 to +2.5%) | **+4.8%, CPU −2.3%** |

If the sending owner alone set the rate, the second cut should have given about +6%. It gave nothing measurable. That argues against the sending owner binding on its own, though a cut this small sits close to the noise.

The multi-frame commit does help 100 connections. It is kept as a patch, not merged.

### 2. Both owners at once: no joint gain

The open-on-reader prototype ([OPEN_ON_READER.md](OPEN_ON_READER.md)) moves AES-GCM off the receiving owner. A four-arm A/B, with arm order rotated each round:

| Arm | Bulk | 100 connections |
|---|---|---|
| multi-frame (sender cut) | +0.4% | +6.4% |
| open-on-reader (receiver cut) | **+5.4%**, every round between +4% and +11% | −3.5% |
| both | +5.3% | −1.6% |

Open-on-reader's gain is small but consistent: positive in every round. Adding the sender cut to it adds nothing.

Behind that gain, measured with the label and scratch builds on one droplet:
- **Before:** in the main profile, decryption (`openApplicationPathInto`) cost the receiving owner about 0.68 µs per packet.
- **With the prototype:** the receiving owner went from 4.06 to 3.70 µs per packet, so it saved only about 0.36. The rest went to the prototype's checks and copying.
- **Reader:** it took on about 0.85 µs per packet, from 1.66 to 2.51.

For reference, the 12-03 trace in OPEN_ON_READER.md measured the receiving owner running about 0.81 of the time on main (0.69 with the prototype), and the sending owner about 0.89.

### 3. The congestion controller: swapping it didn't help

Bulk with `CongestionControlNewReno` instead of BBR, interleaved over four rounds: NewReno about 292 MB/s, BBR about 306, quic-go about 420. Replacing BBR with NewReno didn't improve Bulk, so BBR's model specifically isn't the gap. That doesn't show congestion control in general imposes no limit.

### 4. ACK frequency: not the cause

ACK decimation already exists (`ack_delay.go`). After 100 ack-eliciting packets (50 since 2027-01-01), the receiver acknowledges every 20th one. It holds an ACK for at most `max(minRTT/4, 1 ms)` (since then, `max(minRTT/16, 1 ms)` once it covers two packets), and never past the `max_ack_delay` it advertises.

Counted over one run, across both ends of the process, immediate ACKs came from:
- the 20-packet threshold: 17,075, about 1 per 20 of 343,000 packets;
- packet-number gaps: 14;
- ECN-CE: none.

Lowering the 1 ms floor to 100 µs, or turning decimation off, didn't lower the RTT and made Bulk no faster. Flow-control frames are negligible: 43 MAX_DATA and 77 MAX_STREAM_DATA in a run.

### 5. The window: fills because of queueing, not the cause

The sender has nothing to send about 55% of the time. Most of that time its window is full with frames waiting: 34–39% of the time on Linux, 57% on macOS. The RTT at those moments is four to five times its minimum, about 1.2 ms against about 0.25 ms.

Throughput doesn't follow the window, though. Runs with larger windows had proportionally longer RTTs at the same rate:

| Window at stalls | In flight | Smoothed RTT | Bulk |
|---|---|---|---|
| 351 KiB | 330 KiB | 930 µs | 297 MB/s |
| 375 KiB | 348 KiB | 975 µs | 298 MB/s |
| 629 KiB | 551 KiB | 1.52 ms | 307 MB/s |

This is Little's law at a fixed rate: a larger window lengthens a queue in front of a stage that delivers about 300 MB/s regardless. BBR's bandwidth estimate, about 440 MB/s, sits above what's delivered.

### 6. Where the queue sits: in the kernel, in front of the receiving socket

The receiving owner's own receive queue varied between runs, from a mean of 2 to means of 91–149, often reaching its cap. The cap is 256 for a dialled client's socket and 1024 for a listener's (`udp_server.go`). The kernel's queue, sampled from `/proc/net/udp` during Bulk, was consistent:

| Busiest socket's kernel receive queue | Mean | Max |
|---|---|---|
| photon (the dialled client's socket, the receiver) | **267 KiB** | 954 KiB |
| quic-go | 1 KiB | 3 KiB |

`/proc/net/udp`'s `rx_queue` counts the memory charged to the socket, each queued packet's buffer overhead included, not payload bytes. A queued datagram of about 1,400 bytes is charged roughly 1.4–2.3 KB, depending on its buffer, so 267 KiB is roughly 115–200 datagrams. At this rate that is roughly 0.5–0.9 ms of queueing, the same order as the RTT inflation of §5 (about 1 ms), though not measured exactly. quic-go's queue is near empty by the same measure.

The receiver's socket reader, timed in the scratch build, spent its time:
- **in `recvmmsg`:** 68–78%, at 7.8 datagrams per call out of a possible 8 (`receiveBatch`). Calls nearly always return full, and the sampled queue was rarely empty, but neither shows data was queued throughout each wait;
- **blocked on the owner's full queue:** 15–25%;
- **on its own work:** about 7%.

### 7. Whether the reader is slow in the kernel: no

Kernel profiles of the same Bulk run (`cycles:k`, all CPUs, same bytes moved) show photon using about 26% more kernel time than quic-go in total. The largest entry points:

| Kernel time (samples), same bytes | photon | quic-go | Difference |
|---|---|---|---|
| `sendmsg` | ~12.0K | ~9.3K | +28% |
| `net_rx_action` (loopback receive delivery, run on the sending CPU) | ~6.3K | ~4.9K | +28% |
| `recvmmsg` | ~8.2K | ~7.8K | +5% |

These rows aren't exhaustive. Nearly all of the difference is on the sending CPU: in `sendmsg` and in the loopback delivery it triggers. The reader's own `recvmmsg` costs about the same.

So the reader's longer time in `recvmmsg` isn't kernel receive work. It's about 3.3 µs per datagram here. For comparison, quic-go's reader came to about 2.2: 0.25 running plus 0.42 in syscalls at about 310,000 packets a second, from a goroutine trace on another droplet the same day. Droplets differ by up to about 30%, so that comparison is approximate. The extra time is spent waiting or descheduled.

Over a full transfer, the two implementations look alike on the wire:
- **Batching:** about 11 segments per GSO send each.
- **Small datagrams from the receiver:** about one per 30 data packets for photon and one per 29 for quic-go.

The capture covered only part of a run, and it doesn't fully agree with §4's count of about one ACK trigger per 20 packets over a whole run, so read the ACK ratios as the same order rather than equal. A capture taken early in a transfer showed photon sending 2–3 segments per GSO send. That was slow start, not steady state. Why photon's sending CPU spends 28% more kernel time with the same batching is still open.

### 8. Competition for four cores: not the cause

The same comparison on a c-8 droplet (8 dedicated vCPUs), three rounds:

| | photon | quic-go | Throughput | CPU per byte | Throughput × CPU ratio |
|---|---|---|---|---|---|
| GOMAXPROCS 4 | 362 MB/s, 8.97 ns/B | 495 MB/s, 7.00 ns/B | 0.73× | 1.28× | 0.93 |
| GOMAXPROCS 8 | 304 MB/s, 11.53 ns/B | 432 MB/s, 9.05 ns/B | 0.70× | 1.27× | 0.89 |

Twice the cores leave the ratio where it was on c-4. The c-4 scoreboard row (SCOREBOARD.md) gives 0.71× throughput at 1.22× CPU per byte, a product of 0.87.

### Also measured: the receiving owner alone

Statistics published once per receive burst instead of per packet cut the receiving owner from 4.18 to 3.80 µs per packet in one labelled profile (−9%). Bulk moved +1.0% over five rounds, within noise, and CPU per byte didn't change.

Single-profile per-packet figures vary by about 30% between droplets. So together with §2, this neither confirms nor rules out the receiving owner as a main factor. The one receiver cut with a consistent gain is open-on-reader's +5%. (Superseded: the causal probe in [Update 2026-12-19](#update-2026-12-19-what-moved-bulk) shows the receiving owner sets the rate, and several merged receiver cuts each gained 1–3.6%.)

## What stands

This is as of 2026-12-12; [Update 2026-12-19](#update-2026-12-19-what-moved-bulk) revises the second point and the levers.

- **CPU per byte correlates with most of the gap.** Throughput relative to quic-go is about 0.87–0.93 of 1 / (CPU per byte relative to quic-go), on c-4 and c-8 and at GOMAXPROCS 4 and 8. That is a correlation, not a measured cause, and the remainder is unexplained.
- **No single stage was found to own the gap.** The cuts tried removed about 2–9% of one goroutine's work. Only open-on-reader gave a consistent Bulk gain (+5%), and the rest were within the noise of a five-round A/B. Small cuts can't separate "no single stage binds" from "a stage binds, but the cut was too small to show".
- **Two open questions:**
  - why photon's sending CPU spends 28% more kernel time per byte (in `sendmsg` and loopback delivery) with the same batching;
  - what the socket reader waits on inside `recvmmsg`, given that its calls nearly always return a full batch.

## Levers, for a later push

If the CPU-per-byte correlation reflects a cause, each needs to remove several percent of total CPU per byte to show up in Bulk:
- **GRO on receive (`UDP_GRO`):** one copy and one syscall slot for many datagrams. quic-go v0.65 doesn't use it ([LINUX_IO.md](LINUX_IO.md)), so it could take photon past quic-go rather than only level with it. (It did, and is on by default since 2026-12-22 on kernels known to be safe: [UDP_GRO.md](UDP_GRO.md).)
- **Open-on-reader, done properly:** the prototype moved about 0.68 µs of decryption to the reader but saved the owner only about 0.36 (§2). Its +5% is the one measured gain.
- **Fewer receive layers:** about 0.6 µs per packet between taking a datagram and handling it, spread over five functions. Largely taken by #182–#187 and the established-flow fast path ([RECEIVE_FAST_PATH.md](RECEIVE_FAST_PATH.md)).
- **The sending CPU's kernel cost:** find the 28%.
- **Committing several frames per write call:** +4.8% on 100 connections, unmerged.

## Update 2026-12-19: what moved Bulk

From 2026-12-18 to 19, a run of changes (#182–#192) took Bulk on c-4 from about 0.72× quic-go to **0.85×**. Twenty interleaved runs of each at `main` 7ce5030 gave photon 353.8 MB/s (median) against quic-go's 414.3. Most of the changes cut the receiving owner's work per packet, which §2 and §6 pointed at, and the causal probe below confirms.

### The changes

Each row is an interleaved A/B against the `main` of its day, on one droplet: seven rounds for #183, #184, #186 and #187, nine for the rest. Figures are from each PR's results table; #182's squash commit message carries an earlier run (+4.7%) from before review trimmed the change.

| PR | Change | Bulk | CPU per byte |
|---|---|---|---|
| #182 | Per-packet fast paths on the receiving owner (receive diet, round 1) | +3.6% | −2.9% |
| #183 | STREAM fast paths in frame validation, early auto-release exit (round 2) | +1.1% | −1.1% |
| #184 | Tuple and CID lookups once per flow (round 3) | +1.6% | −1.7% |
| #186 | Established flows skip the routing layers ([RECEIVE_FAST_PATH.md](RECEIVE_FAST_PATH.md), stage 1) | +1.1% | −0.6% |
| #187 | Cached network owner, gated route sync (stage 2) | +2.0% | −1.5% |
| #188 | Receive bursts of 64 datagrams, not 16, ending early where waiting would cost ([SENDER_OWNER.md](SENDER_OWNER.md)) | +3.3% | −5.9% |
| #189 | One stream lock per STREAM frame; the frame type read once per sent packet | +1.8% | — |
| #190 | Per-datagram statistics skip the path's connection-ID check | within noise | −0.8% |
| #191 | STREAM-only packets decoded and dispatched without boxing each frame | +3.3% | −3.1% |
| #192 | `usable()` without copying the peer ID; one path check per queued STREAM frame | within noise | −1.2% |

#181 (`AcceptStream` without a round trip) is an RPC change. #185 is the fast path's design document.

### Which owner sets the rate: a causal probe

A scratch build spins for a set time on each STREAM packet one owner handles: before building it on the sender, or before dispatching it on the receiver. With 200 ns added, nine interleaved rounds each, at #191:

| Where the 200 ns goes | Bulk |
|---|---|
| Receiving owner | −5.8% |
| Sending owner | −3.6% |

At about 352 MB/s of stream payload, with 1,200–1,400 bytes of it per packet, each packet has 3.4–4.0 µs, so 200 ns is 5–6% of it. The receiving owner sets the rate about one for one, and the sending owner about 60%. Probes before #188 gave the receiver about −5.6% and the sender a quarter to a third of that: cutting the receiving owner's work has moved part of the bound to the sender.

This settles what §2 and the "Also measured" note left open. The receiving owner was a main factor, and the earlier five-round cuts were too small to show it.

A labelled profile at #191 (60 rounds) has the sending owner on CPU 82% of the run and the receiving owner 70%. Neither is saturated, yet both are on the critical path. The receiving owner's loop overhead, outside handling datagrams and sending, is about 8% of its time after #188. Decryption (`gcmAesDec`) is 18% of it, the same work quic-go does.

### Tried and not kept

| Idea | Result |
|---|---|
| Stamping each datagram's receive time on the socket reader, once per `recvmmsg` batch, as quic-go does (saves the receiving owner's `time.Now`, 2–5% of it) | Bulk **−3.4%**, with low outlier rounds. The likely cause is that queue wait then counts toward the reported ACK delay, which shifts the peer's RTT samples and pacing |
| The burst's start time plus the monotonic time since, one clock read instead of two (`base.Add(time.Since(base))`) | Only 56 → 42 ns per read on `kvm-clock`; Bulk flat, 100 connections −2% |
| Capping the congestion window at 128 KiB, about twice the bandwidth-delay product (scratch) | Bulk flat (335 vs 339 MB/s); the standing queue below doesn't cost throughput |
| No per-datagram statistics at all (a ceiling, scratch) | Bulk +2.5%; #190 took the cheap part of it |
| No copy of written bytes on the sending owner (a ceiling, scratch: frames alias the benchmark's constant payload) | Bulk **+2.1%**, CPU −2.0%. Moving the copy to the writer's goroutine would land near +1%, so it wasn't built |
| The STREAM frame stored inline in the send item, no allocation per sent frame (2026-12-14, local branch) | Allocations −22%, Bulk +0.3%, CPU per byte unchanged |

### Other observations

- **No loss:** in 20 runs with per-run statistics, the sender declared no packet lost.
- **A standing queue:** the sender's smoothed RTT is 700–1,600 µs against a minimum of 150–265 µs, with a congestion window of 340–700 KiB against a bandwidth-delay product of about 68 KB. Capping the window (above) didn't change throughput.
- **A low tail of photon's own:** in 20 interleaved runs at 8af6f7d, 5 of photon's fell to 293–326 MB/s against a typical 333–348, while quic-go's stayed within 403–418. It isn't loss. Compare medians over nine or more rounds; five-round medians moved ±3% on Bulk.
- **Garbage collection isn't it:** photon allocated 0.21 bytes per byte before #191 (0.17 after) against quic-go's 0.11, yet ran fewer GC cycles in the same run (37 against 49).

### Next

Photon's own profile has run out of obvious targets: the remaining per-packet costs on both owners are spread across many functions, each worth 1–2%. The next step is a side-by-side with quic-go, instructions per received packet on each implementation's receiving goroutine matched function by function, to find the costs quic-go doesn't have at all.

