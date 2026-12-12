# What limits Bulk on Linux: an investigation

Status: measured 2026-12-12 against quic-go v0.65.0. The A/Bs ran at `main` f25bcad, the scoreboard at ff3a98b; f25bcad adds only #170, which changes nothing without its build tag. No fix is proposed here. The point is to record what was tested, how much each test could detect, and what the measurements leave standing, so the dead ends aren't walked again.

## Summary

On DigitalOcean droplets (4 or 8 dedicated vCPUs, Ubuntu 24.04, kernel 6.8), photon's Bulk throughput is about 0.70–0.73× quic-go's. On macOS it is ahead, at about 1.14×.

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

ACK decimation already exists (`ack_delay.go`). After 100 ack-eliciting packets, the receiver acknowledges every 20th one. It holds an ACK for at most `max(minRTT/4, 1 ms)`, and never past the `max_ack_delay` it advertises.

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

Single-profile per-packet figures vary by about 30% between droplets. So together with §2, this neither confirms nor rules out the receiving owner as a main factor. The one receiver cut with a consistent gain is open-on-reader's +5%.

## What stands

- **CPU per byte correlates with most of the gap.** Throughput relative to quic-go is about 0.87–0.93 of 1 / (CPU per byte relative to quic-go), on c-4 and c-8 and at GOMAXPROCS 4 and 8. That is a correlation, not a measured cause, and the remainder is unexplained.
- **No single stage was found to own the gap.** The cuts tried removed about 2–9% of one goroutine's work. Only open-on-reader gave a consistent Bulk gain (+5%), and the rest were within the noise of a five-round A/B. Small cuts can't separate "no single stage binds" from "a stage binds, but the cut was too small to show".
- **Two open questions:**
  - why photon's sending CPU spends 28% more kernel time per byte (in `sendmsg` and loopback delivery) with the same batching;
  - what the socket reader waits on inside `recvmmsg`, given that its calls nearly always return a full batch.

## Levers, for a later push

If the CPU-per-byte correlation reflects a cause, each needs to remove several percent of total CPU per byte to show up in Bulk:
- **GRO on receive (`UDP_GRO`):** one copy and one syscall slot for many datagrams. quic-go v0.65 doesn't use it ([LINUX_IO.md](LINUX_IO.md)), so it could take photon past quic-go rather than only level with it.
- **Open-on-reader, done properly:** the prototype moved about 0.68 µs of decryption to the reader but saved the owner only about 0.36 (§2). Its +5% is the one measured gain.
- **Fewer receive layers:** about 0.6 µs per packet between taking a datagram and handling it, spread over five functions.
- **The sending CPU's kernel cost:** find the 28%.
- **Committing several frames per write call:** +4.8% on 100 connections, unmerged.
