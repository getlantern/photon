# Receiving merged datagrams with UDP_GRO: design

Status: implemented (`internal/transport/udp_gro_linux.go`), and on by default since stage 3, on kernels known to be safe ("ECN and the kernel version"). `PHOTON_DISABLE_GRO=1` turns it off. Proposed 2026-12-22, from a scratch build's measurements. Follows [LINUX_IO.md](LINUX_IO.md), which set `UDP_GRO` aside, and [BULK_LINUX.md](BULK_LINUX.md), which lists it as an untried lever.

## Summary

Linux can hand a UDP receiver a run of equal-sized datagrams from one sender as a single large read, instead of one read slot, one kernel buffer and one trip through the network stack each. photon already sent that way (`UDP_SEGMENT`, GSO), and now receives that way too. quic-go v0.65 doesn't.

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

So the kernel does merge datagrams that arrive one at a time, and when it can't, the cost is small. Two hosts over real network cards came next.

### Between two hosts

2026-12-22, at `main` 424637b: two c-4 droplets on one private network (`virtio_net`, MTU 1500, no segmentation offload, so datagrams cross one by one). A downloading client, with the option on or off at both ends, arms rotated. The link tops out near 225 MB/s, so the gain shows as CPU, not throughput. "Machine" is the receiving host's whole CPU time per byte, interrupts included. Medians:

| Condition | Rounds | Off | On | quic-go |
|---|---|---|---|---|
| Bulk | 5 | 224.0 MB/s, 6.57 machine ns/B | 223.9, **5.83 (−11%)** | 227.8, 7.00 |
| 100 connections | 4 | 219.9 MB/s, 10.63 | 219.8, 9.51 (−11%, ranges overlap) | 232.3, 12.73 |
| 10 ms delay, 0.1% loss | 4 | 192.9 MB/s, 6.93 | 194.1, **6.25 (−10%)** | 15.8, 20.09 |
| 10 ms delay, 1% reordered | 4 | 214.1 MB/s, 6.88 | 212.9 (−0.6%), **6.04 (−12%)** | 130.0, 7.66 |
| Request and response, one at a time | 14 | p50 356 µs, 148 process µs | 353 µs, 145 µs: no difference, each lower in 7 of 14 | 329 µs, 125 µs |

With it on, a read returned about 5 to 7 datagrams (estimated from bytes and the kernel's delivery count), against about 1 with it off.

So stage 3's condition is met: CPU per byte falls on two hosts, and nothing gets worse by more than noise.

## Design

### Reading

On Linux, `newBatchReader` sets `UDP_GRO` on the socket, where the kernel is known to keep ECN marks apart ("ECN and the kernel version"). If the kernel refuses the option, the reader works as it does now.

**If `recvmmsg` isn't available,** a reader today falls back to single 2 KiB reads. With `UDP_GRO` set, those would truncate merged messages. So a reader with the option on reads one message at a time with `recvmsg` instead, into the same 64 KiB buffer, and splits it the same way.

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

Kernels before 6.9 could do that: the IP layer flags the mismatch, but `udp_gro_receive_segment` ignored the flag. Upstream commit 5babae777c61 fixed it in 6.9-rc7, and stable releases took it. photon trusts these:

| Series | Trusted from |
|---|---|
| 5.10 | 5.10.217 |
| 5.15 | 5.15.159 |
| 6.1 | 6.1.91 |
| 6.6 | 6.6.31 |
| 6.8 | 6.8.10 |
| 6.9 | 6.9.1 |
| 6.10 and later | always |

For 5.10 to 6.8, the source was checked: the release named has the fix, and the one before doesn't. 6.9.0 has it too, but isn't trusted, because release candidates from before the fix are also numbered 6.9.0 and their names don't always say they are candidates. Any other series, 6.7 included, counts as unfixed.

**Finding the upstream version** (`udp_gro_kernel_linux.go`). Ubuntu's and Debian's release names don't give it: `6.8.0-155-generic` is built from 6.8.12. Ubuntu's `/proc/version_signature` and Debian's build string do, so those are read first. Red Hat 9's 5.14 kernels say nothing about which fixes they carry, so they count as unfixed.

**On other kernels** the reader keeps ordinary reads, unless the operator sets `PHOTON_GRO=1` after checking with `scripts/udp-gro-check`. The check first shows that same-mark datagrams merge: without that, a kernel that merges nothing passes for the wrong reason. On the bench droplet (Ubuntu's 6.8.0-155), over IPv4 and IPv6, one mark merged 32 to a read, alternating marks never merged, and every mark was right.

### Buffers

Four 64 KiB buffers per reader would be 256 KiB per socket, and a dialled connection has its own socket. An idle connection must not hold them:
- they come from a shared pool, taken when a read is about to run;
- when nothing is queued, they go back **before** the reader parks in the poller, and are taken again when it wakes.

In practice few readers hold them at once: peak memory with 100 busy connections was 110 MiB with it on and off.

### Raw reads

Once the application reads non-QUIC packets (`ReadNonQUICPacket`), the reader switches to single reads into a 64 KiB array (`largeReads`). With `UDP_GRO` set, such a read can also return several merged datagrams, and the scratch would have passed them up as one. So with `UDP_GRO` on, the batch reader takes the raw reads as well, since it already splits messages. Every segment is kept whatever its size, as now: one above 2 KiB gets its own allocation.

### Sockets the application lent

A `Transport` can run on the application's own socket, which it may keep using afterwards. A merged message still queued at hand-back would then reach the application as one oversized datagram. So `UDP_GRO` is set only on sockets photon opened. Lent sockets keep today's reads until there is a tested way to hand them back.

### Turning it off

`PHOTON_DISABLE_GRO`, like `PHOTON_DISABLE_GSO`, so a driver problem in the field doesn't need a new build. It overrides `PHOTON_GRO=1`.

## Stages

1. **Build it, off by default.** Done (#205). On one droplet over loopback, 9 rounds, Bulk was 438.5 MB/s, against 384.1 for the same build with it off and 419.7 for quic-go, at 6.26, 7.60 and 7.93 CPU ns/B.
2. **Measure on two droplets,** with loss and reordering too. Done: "Between two hosts".
3. **Turn it on by default, on safe kernels,** if Bulk's CPU per byte falls on two hosts and no workload gets worse by more than noise. Done: both hold. With no settings, the bench droplet uses it (7 rounds over loopback: 434.7 MB/s, 382.4 with `PHOTON_DISABLE_GRO=1`, 420.3 for quic-go).

## Validation

- **Splitting:** a burst with a short last datagram, a single datagram, and an oversized segment among good ones. Every valid datagram arrives intact, with its own length, and only the oversized one is dropped.
- **ECN:** the kernel check above, IPv4 and IPv6, on each kernel we deploy. The version gate has its own test.
- **Raw reads:** a burst read through `ReadNonQUICPacket` arrives as separate packets, including one that was queued before the switch, and packets above 2 KiB arrive whole.
- **Startup:** datagrams queued before the reader starts are all delivered.
- **Idle memory:** an idle dialled connection holds no large buffer.
- **Lent sockets:** the option is never set on one.
- **Fallback:** with the option refused or disabled, the reader behaves as now. With `recvmmsg` returning `ENOSYS`, merged messages are still split.
- **Mutation checks** on each, and the root, transport and interop suites on Linux with GRO on. They pass with the scratch, which has the raw-read bug above, so they don't replace these tests.

## What this doesn't address

RPC latency stays at about 1.18× quic-go's on this droplet (125.8 against 106.9 µs). Its datagrams are small and arrive alone, so there is nothing to merge.

## Alternatives considered

- **Splitting the owners' work differently.** Set aside: see the summary.
- **Reading straight into the pooled buffers,** by giving each message an array of 2 KiB buffers each cut to the expected segment size. It saves the copy, but a wrong guess at the size puts datagrams across buffer boundaries. Worth trying only if the copy shows up in a profile.
- **A larger `recvmmsg` batch without GRO.** Fewer system calls, but every datagram still crosses the kernel alone, which is where the cost is.
