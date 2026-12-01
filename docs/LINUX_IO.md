# Batched UDP I/O on Linux

Status: proposal. On Linux, photon makes one system call for every UDP datagram it sends or receives. quic-go batches both. Batching is the largest performance gap left between them on Linux.

## Problem

Measured on 2026-11-30: a DigitalOcean c-4 droplet (4 dedicated vCPUs, Ubuntu 24.04, kernel 6.8, Go 1.26.1), `main` at 6bb1ac9, the interop scoreboard, three rounds each:

| Row | photon | quic-go |
|---|---|---|
| Bulk | 72–77 MB/s, 30–31 cpu-ns/B | 423–425 MB/s, 7.8 cpu-ns/B |
| 100 connections | 34–38 MB/s, 82 cpu-ns/B | 364–389 MB/s, 9.8 cpu-ns/B |
| RPC | 256–268 µs CPU, 163–168 µs latency per call | 149–157 µs CPU, 102–105 µs latency |
| Idle memory | 88 KiB per connection | 81.5 KiB |

The same rows on macOS put photon at about 1.1× quic-go's RPC CPU and at parity on bulk transfer. Darwin has no segmentation offload, so neither implementation batches there.

**The profiles show the cause.** The CPU profiles of the Bulk row, normalised per byte transferred:
- photon's `sendmsg` costs about 6× quic-go's, and its receive system calls about 2×;
- AES-GCM sealing and opening cost about the same in both.

photon sends each datagram with its own `sendmsg` and reads each with its own `recvmsg`. It doesn't use `UDP_SEGMENT`, `sendmmsg`, `recvmmsg` or `UDP_GRO`. quic-go v0.65:
- **sends** with generic segmentation offload (GSO): one `sendmsg` carries up to 20 KiB of equally sized packets (about 14 at 1452 bytes), with a `UDP_SEGMENT` control message giving the segment size, and the kernel splits it;
- **reads** with `recvmmsg`, eight datagrams per call (`ipv4.PacketConn.ReadBatch`);
- **detects GSO** with `getsockopt(UDP_SEGMENT)`, and turns it off for a socket whose send fails with `EIO` (a device without transmit checksum offload).

## Design

### Phase A: receive in batches

On Linux, a reader of a `*net.UDPConn` receives with `recvmmsg` through the socket's `syscall.RawConn`, filling up to 8 pooled 2 KiB buffers (#83) per call, each with its own control-message buffer.
- **Per datagram, nothing changes.** Each becomes a `receivedUDP` exactly as today: its ECN marking from its control messages, truncation from its `msg_flags`, and its own pooled buffer. The owner and the shard routing don't change.
- **`recvmmsg` returns what is queued, up to the batch, without waiting** for the rest (no `MSG_WAITFORONE` timeout), so batching adds no latency. When nothing is queued, the reader parks in the poller, as `recvmsg` does today.
- **Fallbacks.**
  - Raw reception (`ReadNonQUICPacket`) keeps the single 64 KiB read.
  - So do readers on other platforms, and of `PacketConn`s that aren't `*net.UDPConn`.
  - A `recvmmsg` that fails with `ENOSYS` (no kernel support) turns batching off for that socket.
- **No GRO.** Receive coalescing (`UDP_GRO`) would hand the reader one large buffer of several datagrams, which conflicts with the 2 KiB pooled buffers. quic-go doesn't use it either. It can be revisited once the rest is measured.

The `syscall.RawConn` is the only Linux-specific dependency. The `mmsghdr` layout and the `SYS_RECVMMSG` number come from `golang.org/x/sys/unix`.

### Phase B: send with GSO

**Batches.** The owner's send pass collects consecutive packets that can share one `sendmsg` into a batch buffer, and sends the batch with a `UDP_SEGMENT` control message. Packets join a batch when all of these hold:
- the same socket (`Outbound.Local`), peer and ECN marking (one `IP_TOS` control message covers every segment);
- every segment the same size, except that the last may be shorter;
- no more than 20 KiB, matching quic-go's batch, or 64 segments, the kernel's limit.

**What breaks a batch.** These packets are always sent on their own:
- MTU probes (`Outbound.mtu`), migration probes and other path-validation packets;
- packets larger than the base path's limit (`baseLarge`, `large`);
- foreign or forwarded writes, stateless resets and cached close packets.

Each of these keeps the per-datagram error handling it has today.

**Scheduling: bursts per connection.** The endpoint's scheduler moves to the next connection after every packet (`nextDatagramInto`'s cursor). With several connections sending, consecutive packets then never share a peer, and batches would hold one packet. The send pass will instead ask the same connection for packets until:
- its burst reaches the batch's limits;
- or the connection has nothing ready, because of pacing, congestion, flow control or no data;
- or a packet breaks the batch.

Only then does it move on. Pacing still governs: a connection the pacer holds back yields no packet, so a burst never exceeds the pacing budget. The send pass's bound of 64 datagrams per turn counts segments, so commands, packets and timers wait no longer than they do now.

**Storage.** The batch buffer belongs to the owner, as `packetStorage` does today. Each packet is sealed straight into it, at the batch's current end. The send pass keeps each packet's `Outbound` descriptor until the batch is written, for error handling and ECN commitment.

**Errors.**
- A batch that fails applies `HandleWriteError` to every packet in it, as their individual sends would have.
- `EIO` turns GSO off for that socket, and the batch's packets are sent again one at a time from the batch buffer.
- The ECN fallback (`writeWithECNFallback`) works per batch: a marking the path rejects is retried without it, for the whole batch, and each packet's commitment is corrected.

**Detection.** GSO is on for a `*net.UDPConn` on Linux when `getsockopt(UDP_SEGMENT)` succeeds. It is off for borrowed `PacketConn`s that aren't `*net.UDPConn`, on other platforms, and when an environment variable or option disables it. `ConnectionState.GSO`, listed as missing in API_PARITY.md, reports whether it is in use.

### Later: `sendmmsg` across connections

A server whose send pass alternates between many peers may form short GSO batches. `sendmmsg` can carry several batches, to different peers, in one call. Measurements after phase B decide whether it's worth doing.

## Interactions

- **Multipath and migration.** Different paths use different sockets or peers, so their packets fall into different batches. Path probes are sent on their own.
- **Sharding.** One reader feeds several owners. It routes each datagram of a `recvmmsg` batch to its shard, as it routes single datagrams today. Each shard's owner forms its own GSO batches.
- **Customisation (CUSTOMIZATION.md §9.3).** The planned `PacketTransformer` is batch-shaped: `Encode(dst, src [][]byte, segSize int, peer)`. A GSO batch is exactly such a group: one peer, one segment size. Phase 5 of that plan places batching under the hook. Nothing here prevents it, and the batch boundaries are the ones the hook needs.
- **Amplification limits and ECN accounting** are per packet, and unchanged: each packet is accounted when it is built, as today.

## Phases

| Phase | Delivers | Verified by |
|---|---|---|
| A | `recvmmsg` readers on Linux | The transport, root and interop suites on Linux (CI's ubuntu jobs run them). New tests: a batch's datagrams arrive with their own ECN markings and peers; truncation is reported per datagram; raw reception still reads datagrams of any size; a fallback socket reads one datagram at a time. Droplet scoreboard. |
| B | Per-connection bursts and GSO sends | The same suites. New tests: batch keys (a change of peer, size or ECN marking starts a batch; a short packet ends one); probes and resets are sent alone; a failed batch applies its error to every packet; `EIO` turns GSO off and resends one at a time; fairness, with no connection holding the send pass beyond its burst. Droplet scoreboard, including 100 connections. |
| Later | `sendmmsg` across connections | Droplet scoreboard, 100 connections. |

**Success.**
- Linux Bulk and 100-connection rows within 1.5× of quic-go's throughput and CPU per byte.
- Linux RPC no worse.
- macOS rows unchanged.

## Open questions

1. **Batch size.** 20 KiB matches quic-go and bounds the latency a burst adds. 64 KiB, the kernel's limit, halves the system calls again for bulk senders.
2. **Burst fairness.** A burst of one batch per connection per visit is proposed. Servers with many busy connections may want a smaller burst, or `sendmmsg`.
3. **The `recvmmsg` batch.** quic-go uses 8. A larger batch saves system calls under load and costs buffers held per reader.
4. **A switch.** An environment variable alone, as quic-go has, or also a `Config` field to turn GSO off, for debugging or for paths where segmentation misbehaves.
