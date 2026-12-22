# Receiving merged datagrams with UDP_GRO: design

Status: stage 1 is implemented (`internal/transport/udp_gro_linux.go`), off unless `PHOTON_GRO=1`. Proposed 2026-12-22, from a scratch build's measurements. Follows [LINUX_IO.md](LINUX_IO.md), which set `UDP_GRO` aside, and [BULK_LINUX.md](BULK_LINUX.md), which lists it as an untried lever.

## Summary

Linux can hand a UDP receiver a run of equal-sized datagrams from one sender as a single large read, instead of one read slot, one kernel buffer and one trip through the network stack each. photon already sends that way (`UDP_SEGMENT`, GSO). It doesn't receive that way, and neither does quic-go v0.65.

A scratch build that does took Bulk on the c-4 droplet from 0.92× to **1.03× quic-go**, with CPU per byte **down 17%**.

This replaces the step planned next, a design for splitting the two owners' work differently. Moving work between goroutines was measured several times and didn't pay ([OPEN_ON_READER.md](OPEN_ON_READER.md), [RECEIVE_FAST_PATH.md](RECEIVE_FAST_PATH.md) stage 3). This removes work.

## Measurements

One binary at `main` c65cf5b, the scratch switched by an environment variable, arms rotated every round, on one c-4 droplet (4 vCPUs, kernel 6.8). Medians:

| Workload | Rounds | `main` | With GRO | quic-go |
|---|---|---|---|---|
| Bulk, MB/s | 7 | 386.8 | **432.1 (+11.7%)** | 418.7 |
| Bulk, CPU ns/B | 7 | 7.62 | **6.33 (−17%)** | 7.95 |
| 100 connections, MB/s | 5 | 339.9 | **382.2 (+12.5%)** | 334.7 |
| 100 connections, CPU ns/B | 5 | 11.15 | **9.98 (−10%)** | 10.58 |
| RPC, µs | 5 | 127.2 | 125.8 (within noise) | 106.9 |
| Handshake p50, µs | 3 | 2510 | 2520 (within noise) | not run |
| Handshake, KiB allocated | 3 | 370 | **628** | not run |

In these 7 rounds, the Bulk ranges for `main` (382–389) and GRO (422–442) don't overlap, but GRO's and quic-go's (411–424) do slightly. A longer run of just that pair, 20 rounds, separates them: 436.3 MB/s (432–441) with GRO against 416.9 (411–425), higher in all 20, or 1.05×, at 6.27 against 7.93 CPU ns/B. The handshake's extra allocation is the scratch's unpooled buffers; "Buffers" below removes it.

### Does it hold beyond loopback?

Loopback delivers a GSO burst to the receiver whole, which is the best case for GRO. Two more tests bound the answer:

| Test | Datagrams per read, off → on | Effect of GRO |
|---|---|---|
| **Nothing to merge:** `lo` with `tx-udp-segmentation` off, so bursts are split before delivery and never merged. photon's Bulk, 7 rounds | about 5.5 → 5.6 per `recvmmsg` (kernel-only test) | Bulk −0.4% (within noise), CPU per byte **+2.3%** |
| **Merging what arrived separately:** a veth pair between two namespaces, with sender TSO and UDP segmentation off, so each datagram crosses alone and the kernel's GRO path merges it. A paced sender and a plain receiver, not photon, at 50, 200 and 400 MB/s | 1.0 → 11.0 | receiver CPU per byte **−41 to −46%**, and the whole machine's busy time down about 30% at 200 and 400 MB/s |

So the kernel does merge datagrams that arrive one at a time, and when it can't, the cost is small. **What isn't shown is a real network card between two hosts,** where merging depends on the driver, on how closely datagrams arrive, and on other traffic between them. That test gates turning this on by default (see "Stages").

## Design

### Reading

On Linux, `newBatchReader` sets `UDP_GRO` on the socket, where the kernel is known to keep ECN marks apart ("ECN and the kernel version"). If the kernel refuses the option, the reader works as it does now.

**`recvmmsg` must work first.** Today a reader whose `recvmmsg` fails with `ENOSYS` falls back to single 2 KiB reads. With `UDP_GRO` set, those would truncate merged messages, and turning the option off wouldn't repair the ones already queued. So the reader checks `recvmmsg` before setting the option, with a one-message call using `MSG_DONTWAIT | MSG_PEEK`, and sets it only if that call doesn't return `ENOSYS`. The peek matters: datagrams can already be queued when the reader starts, and without it a successful check would consume and lose one.

With it set, one message can hold up to 64 KiB, so each `recvmmsg` slot needs a buffer that large: a smaller one truncates the read and loses the datagrams past its end. The reader then:
1. reads up to 4 messages, each into a 64 KiB buffer;
2. takes the segment size from the message's `UDP_GRO` control message, or the message's length if there is none;
3. hands out one datagram at a time, each **copied into its own pooled 2 KiB `readBuffer`**. The last may be shorter.

**Why copy.** It is what resolves the conflict LINUX_IO.md named. Everything after the reader, including the queue, the owner, shard hand-off and reset returns, keeps owning exactly one `readBuffer` per datagram. Slicing the large buffer instead would need reference counts, and one queued datagram would pin 64 KiB. The measurements above include the copy.

### What each datagram keeps

- **Sender and destination** come from the message and apply to each of its datagrams: the kernel merges only datagrams of one flow.
- **The ECN mark** also comes from the message, which is right only if the kernel never merges datagrams whose marks differ. Not every kernel guarantees that; see the next section.
- **Oversized datagrams:** on the QUIC read path, a segment above `MaxReceivedUDPPayload` is dropped on its own, as today, without dropping its neighbours. Raw reads keep them, below.

### ECN and the kernel version

If datagrams marked ECT(0) and CE were merged, one mark would be reported for all of them. photon's ECN counts would then erase or invent congestion signals.

- **Upstream kernels before 6.9 can do that.** The IP layer flags the mismatch, but `udp_gro_receive_segment` ignores the flag in 6.6 and 6.8. It checks it from 6.9 (`net/ipv4/udp_offload.c`).
- **Distributions backport the fix.** Ubuntu's 6.8.0-155, on the bench droplet, keeps marks apart. Over IPv4 on a veth pair, 60,000 datagrams with one mark merged 32 to a read. With alternating ECT(0) and CE, none merged, and every mark was reported correctly. `scripts/udp-gro-check` repeats this over IPv4 and IPv6, and passes there on both.

So a version number alone would exclude kernels that are fine, including the ones we run. `UDP_GRO` is used only when:
- the kernel is 6.9 or later; or
- the operator sets `PHOTON_GRO=1`, stating that this kernel was checked with `scripts/udp-gro-check`. The check first shows that same-mark datagrams merge: without that, a kernel that merges nothing passes for the wrong reason.

Elsewhere the reader keeps ordinary reads.

### Buffers

Four 64 KiB buffers per reader would be 256 KiB per socket, and a dialled connection has its own socket. An idle connection must not hold them:
- they come from a shared pool, taken when a read is about to run;
- when nothing is queued, they go back **before** the reader parks in the poller, and are taken again when it wakes.

### Raw reads

Once the application reads non-QUIC packets (`ReadNonQUICPacket`), the reader switches to single reads into a 64 KiB array (`largeReads`). With `UDP_GRO` set, such a read can also return several merged datagrams, and the scratch would have passed them up as one. So with `UDP_GRO` on, the batch reader takes the raw reads as well, since it already splits messages. Every segment is kept whatever its size, as now: one above 2 KiB gets its own allocation.

### Sockets the application lent

A `Transport` can run on the application's own socket, which it may keep using afterwards. A merged message still queued at hand-back would then reach the application as one oversized datagram. So `UDP_GRO` is set only on sockets photon opened. Lent sockets keep today's reads until there is a tested way to hand them back.

### Turning it off

In stage 1 it is off unless `PHOTON_GRO=1`. Once it is on by default, `PHOTON_DISABLE_GRO`, like `PHOTON_DISABLE_GSO`, turns it off, so a driver problem in the field doesn't need a new build.

## Stages

1. **Build it, off by default** on every kernel (`PHOTON_GRO=1` turns it on), with the tests below and the kernel check. Done: on the droplet, 9 rounds, Bulk is 438.5 MB/s against 384.1 for the same build with it off and 419.7 for quic-go, at 6.26, 7.60 and 7.93 CPU ns/B.
2. **Measure on two droplets** over their private network: Bulk and 100 connections, GRO on and off, plus how many datagrams each read returns. Repeat with loss and reordering added.
3. **Turn it on by default,** on kernels 6.9 and later, only if, on two hosts, Bulk's CPU per byte falls and no workload gets worse by more than noise. Otherwise it stays opt-in, and this document records why.

## Validation

- **Splitting:** a burst with a short last datagram, a single datagram, and an oversized segment among good ones. Every valid datagram arrives intact, with its own length, and only the oversized one is dropped.
- **ECN:** the kernel check above, IPv4 and IPv6, on each kernel we deploy. The version gate, which comes with the default in stage 3, gets its own test.
- **Raw reads:** a burst read through `ReadNonQUICPacket` arrives as separate packets, including one that was queued before the switch, and packets above 2 KiB arrive whole.
- **Startup:** datagrams queued before the reader starts are all delivered, with the `recvmmsg` check in place.
- **Idle memory:** an idle dialled connection holds no large buffer.
- **Lent sockets:** the option is never set on one.
- **Fallback:** with the option refused or disabled, the reader behaves as now. With `recvmmsg` returning `ENOSYS`, the option is never set.
- **Mutation checks** on each, and the root, transport and interop suites on Linux with GRO on. They pass with the scratch, which has the raw-read bug above, so they don't replace these tests.

## What this doesn't address

RPC latency stays at about 1.18× quic-go's on this droplet (125.8 against 106.9 µs). Its datagrams are small and arrive alone, so there is nothing to merge.

## Alternatives considered

- **Splitting the owners' work differently.** Set aside: see the summary.
- **Reading straight into the pooled buffers,** by giving each message an array of 2 KiB buffers each cut to the expected segment size. It saves the copy, but a wrong guess at the size puts datagrams across buffer boundaries. Worth trying only if the copy shows up in a profile.
- **A larger `recvmmsg` batch without GRO.** Fewer system calls, but every datagram still crosses the kernel alone, which is where the cost is.
