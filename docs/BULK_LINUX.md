# What limits Bulk on Linux: an investigation

Status: measured 2026-12-12 at `main` f25bcad, against quic-go v0.65.0. No fix is proposed here. The point is to record what was tested, what was ruled out, and what the measurements leave standing, so the dead ends aren't walked again.

## Summary

On a DigitalOcean c-4 droplet (4 dedicated vCPUs, Ubuntu 24.04, kernel 6.8), photon's Bulk throughput is about 0.71–0.76× quic-go's. On macOS it is ahead, at about 1.14×.

None of these turned out to be the limit on Linux:
- the sending owner's CPU;
- both owners together;
- the congestion controller;
- ACK frequency;
- flow control;
- packet batching;
- competition for cores.

What does hold, on every droplet and core count measured, is that **photon's throughput ratio is close to the inverse of its CPU-per-byte ratio**: about 1.27× quic-go's CPU per byte (user and kernel) and about 0.70–0.73× its throughput.

That fits a chain each packet passes through in order: sending owner, socket writer, kernel, socket reader, receiving owner, ACK. Extra work anywhere on that chain lengthens the cycle, and spare cores don't help. No single stage carries the difference, which is why every targeted cut measured below stayed within the noise.

## Method

- **Bench:** Bulk from the scoreboard (`interop/scoreboard_benchmark_test.go`), one connection downloading 64 MiB, `-test.benchtime 10x` or `30x`, `-test.cpu 4`. Binaries cross-compiled from macOS (`CGO_ENABLED=0`), which run about 3% slower than a native build on the droplet. Both arms of every A/B were built the same way.
- **A/Bs:** five rounds, interleaved on one droplet, order alternated or rotated each round. Only ratios measured on the same droplet are compared: absolute MB/s varies by up to about 30% between droplets.
- **Goroutine split:** the `photonlabels` build tag (#170, [SCOREBOARD.md](benchmarks/SCOREBOARD.md#profiling-one-goroutine)) labels each owner, socket reader and socket writer, so a CPU profile splits by goroutine.
- **Stall accounting:** a scratch build added, under a `photonsendstats` tag, on a local branch that isn't meant to merge:
  - what holds the sender when its send loop finds nothing to send (window, pacer, writes queued, flow control), charged by time to each combination that holds;
  - BBR's model at those moments;
  - the depth of each owner's receive queue;
  - the socket reader's time in `recvmmsg` and blocked on a full owner queue;
  - why each received packet was or wasn't acknowledged at once.
- **Outside the process:**
  - `/proc/net/udp` sampled every 5 ms for the kernel's socket queues;
  - `perf record -e cycles:k -a -g` for kernel time;
  - `tcpdump -i lo` for what crosses the loopback.

## Hypotheses, in the order tested

### 1. The sending owner's CPU per packet: ruled out

The labelled profile puts the sending owner at about 3.2 µs of CPU per data packet:

| Sending owner's work | µs per packet |
|---|---|
| Building and batching packets | ~1.1 |
| Committing the application's writes (`writeStream`: one frame per call, so a 64 KiB write is about 48 calls) | ~0.68 |
| ACK processing | ~0.58 |
| Routing | ~0.4 |

Two cuts were tried, each with a five-round A/B:

| Change | Bulk | 100 connections |
|---|---|---|
| Caching the path's current peer CID for the per-packet path gates | −1.2% (noise) | +1.5% (noise) |
| `writeStream` committing several frames per call, reusing its path and limit checks | −0.3% (noise) | **+4.8%, CPU −2.3%** |

The multi-frame commit helps 100 connections but not Bulk. Kept as a patch, not merged.

### 2. Both owners at once: ruled out

The open-on-reader prototype ([OPEN_ON_READER.md](OPEN_ON_READER.md)) moves AES-GCM off the receiving owner. A four-arm A/B, arm order rotated each round:

| Arm | Bulk | 100 connections |
|---|---|---|
| multi-frame (sender cut) | +0.4% | +6.4% |
| open-on-reader (receiver cut) | **+5.4%** | −3.5% |
| both | +5.3% | −1.6% |

Relieving the sender adds nothing even when the receiver is relieved too. So two owners each running about 0.9 busy don't jointly bind Bulk either.

### 3. The congestion controller: ruled out

Bulk with `CongestionControlNewReno` instead of BBR, interleaved over four rounds: NewReno about 292 MB/s, BBR about 306, quic-go about 420. BBR's model isn't what holds photon back.

### 4. ACK frequency: ruled out

ACK decimation already exists (`ack_delay.go`): after 100 packets the receiver acknowledges every 20th packet, holding an ACK for at most `max(minRTT/4, 1 ms)`, and never past the `max_ack_delay` it advertises. Counted on the receiver over one run:
- 17,075 immediate ACKs at the threshold, about 1 per 20 of 343,000 packets;
- 14 for packet-number gaps;
- none for ECN-CE.

Lowering the 1 ms floor to 100 µs, or turning decimation off, didn't lower the RTT and made Bulk no faster. Flow-control frames are negligible: 43 MAX_DATA and 77 MAX_STREAM_DATA in a run.

### 5. The window: fills because of queueing, not the cause

The sender has nothing to send about 55% of the time. Most of that time its window is full with frames waiting: 34–39% of the time on Linux, 57% on macOS. The RTT at those moments is four to five times its minimum, about 1.2 ms against about 0.25 ms.

Throughput doesn't follow the window, though. Runs with larger windows had proportionally longer RTTs at the same rate:

| Window at stalls | In flight | Smoothed RTT | Bulk |
|---|---|---|---|
| 351 KiB | 330 KiB | 930 µs | 297 MB/s |
| 375 KiB | 348 KiB | 975 µs | 298 MB/s |
| 629 KiB | 551 KiB | 1.52 ms | 307 MB/s |

This is Little's law at a fixed rate: a larger window lengthens a queue in front of a stage that delivers about 300 MB/s regardless. BBR's bandwidth estimate (about 440 MB/s) sits above what's delivered.

### 6. Where the queue sits: in the kernel, in front of the receiving socket

Each owner's own receive queue varied between runs, from a mean of 2 to 91–149 (the cap is 256). The kernel's queue, sampled from `/proc/net/udp` during Bulk, was consistent:

| Busiest socket's kernel receive queue | Mean | Max |
|---|---|---|
| photon (the dialled client's socket, the receiver) | **267 KiB** | 954 KiB |
| quic-go | 1 KiB | 3 KiB |

267 KiB is about 200 packets, about 0.9 ms at this rate: the RTT inflation of §5.

The receiver's socket reader, timed in the scratch build:
- **in `recvmmsg`:** 68–78% of its time, at 7.8 datagrams per call out of a possible 8, so the kernel always has data waiting;
- **blocked on the owner's full queue:** 15–25%;
- **its own work:** about 7%.

### 7. Whether the reader is slow in the kernel: no

Kernel profiles of the same Bulk run (`cycles:k`, all CPUs; same bytes moved) show photon using about 26% more kernel time than quic-go. All of it is on the sending side:

| Kernel time (samples), same bytes | photon | quic-go | Difference |
|---|---|---|---|
| `sendmsg` | ~12.0K | ~9.3K | +28% |
| `net_rx_action` (loopback delivery, charged to the sender) | ~6.3K | ~4.9K | +28% |
| `recvmmsg` | ~8.2K | ~7.8K | +5% |

So the reader's longer time in `recvmmsg` (about 3.3 µs per datagram, against quic-go's reader at about 2.2) isn't kernel receive work. It is time spent waiting or descheduled.

Over a full transfer, both implementations look the same on the wire:
- **batching:** about 11 segments per GSO send each;
- **ACKs:** about one small datagram from the receiver per 30 data packets.

A capture taken early in a transfer showed photon sending 2–3 segments per GSO send. That was slow start, not steady state. Why photon's send side costs 28% more in the kernel for the same batching is still open.

### 8. Competition for four cores: ruled out

The same comparison on a c-8 droplet (8 dedicated vCPUs), three rounds:

| | photon | quic-go | Throughput | CPU per byte |
|---|---|---|---|---|
| GOMAXPROCS 4 | 362 MB/s, 8.97 ns/B | 495 MB/s, 7.00 ns/B | 0.73× | 1.28× |
| GOMAXPROCS 8 | 304 MB/s, 11.53 ns/B | 432 MB/s, 9.05 ns/B | 0.70× | 1.27× |

Twice the cores leave the ratio where it was on c-4.

### Also measured: the receiving owner alone

Statistics published once per receive burst instead of per packet cut the receiving owner from 4.18 to 3.80 µs per packet in one labelled profile (−9%). Bulk moved +1.0% over five rounds (noise), and CPU per byte didn't change.

Single-profile per-packet figures vary by about 30% between droplets, so the receiving owner's CPU isn't shown to set the rate either.

## What stands

- **The rule:** throughput ≈ 1 / (CPU per byte) relative to quic-go, on c-4 and c-8, at GOMAXPROCS 4 and 8.
- **No single stage owns the gap.** Each cut tried removed 2–9% of one goroutine's work, and the effect on Bulk was within noise.
- **Two open questions:**
  - why photon's send path costs 28% more kernel time per byte with the same batching;
  - what the socket reader waits on inside `recvmmsg` when data is always queued.

## Levers, for a later push

Each needs to remove several percent of total CPU per byte to show up in Bulk:
- **GRO on receive (`UDP_GRO`):** one copy and one syscall slot for many datagrams. quic-go v0.65 doesn't use it ([LINUX_IO.md](LINUX_IO.md)), so it could take photon past quic-go rather than level with it.
- **Open-on-reader, done properly:** the prototype moved about 0.68 µs of AES to the reader but saved the owner only about 0.36, the rest going to its validation and copying.
- **Fewer receive layers:** about 0.6 µs per packet between taking a datagram and handling it, spread over five functions.
- **The send side's kernel cost:** find the 28%.
- **Committing several frames per write call:** +4.8% on 100 connections, unmerged.
