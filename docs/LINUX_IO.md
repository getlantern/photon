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
- **No GRO.** Receive coalescing (`UDP_GRO`) would hand the reader one large buffer of several datagrams, which conflicts with the 2 KiB pooled buffers. quic-go doesn't use it either. It can be revisited once the rest is measured. (Revisited 2026-12-22, and now used on kernels known to be safe: the reader copies each datagram into its own 2 KiB buffer. See [UDP_GRO.md](UDP_GRO.md).)

**Measured alone (2026-12-01), phase A gains nothing.** It is built on branch `batched-receive`. On the same droplet scoreboard, Bulk stayed at 70 MB/s, and 100 connections and RPC were unchanged. Receive system-call time fell only from 0.60 to 0.50 s, because each `recvmmsg` mostly found one datagram queued: the receiver keeps up with a sender limited by one `sendmsg` per packet. Phase A therefore ships with phase B, and is measured again once GSO raises the send rate.

The `syscall.RawConn` is the only Linux-specific dependency. The `SYS_RECVMMSG` number and `Msghdr` come from `golang.org/x/sys/unix`. Its `Mmsghdr` arrived only in v0.49 and photon pins v0.48, so photon defines the two-field `mmsghdr` layout itself (a `Msghdr` and a length), or bumps the dependency.

### Phase B: send with GSO

**Batches.** The owner's send pass collects consecutive packets that can share one `sendmsg` into a batch buffer, and sends the batch with a `UDP_SEGMENT` control message. Packets join a batch when all of these hold:
- the same connection, path and packet-number space, with no packet built in that space between them, so a batch is always the space's latest packets (this is what makes rolling the batch back possible, below);
- the same socket (`Outbound.Local`), peer and ECN marking (one `IP_TOS` control message covers every segment);
- every segment the same size, except that the last may be shorter;
- no more than 63 KiB (open question 1), or 64 segments, the kernel's limit.

**The batch invariant.** A batch is the latest packets of its packet-number space, with nothing committed in that space after them, until it is written and its errors are handled. Rollback depends on it, so three rules keep it:
- **Eligibility before commitment.** `nextDatagramInto` returns a packet already committed to recovery, so an incompatible packet would advance the space past the batch. The send pass instead passes the batch's constraints with its request: path, space, segment size and ECN marking. The connection builds a packet only if it can meet them: exactly the segment size, or shorter as the batch's last. Otherwise it declines without committing anything, and the send pass writes the batch and then asks again without constraints.
- **Packet-number skips.** The connection skips application packet numbers on purpose, against optimistic ACKs (`pn_skip.go`). A skip falling due counts as incompatible, so the batch is written and handled before the skip is committed.
- **Nothing else in the space while a batch is open.** That includes the per-datagram packets listed next.

**What breaks a batch.** These packets are always sent on their own:
- MTU probes (`Outbound.mtu`), migration probes and other path-validation packets;
- foreign or forwarded writes, stateless resets and cached close packets.

Each of these keeps the per-datagram error handling it has today.

**Prerequisite: rolling back a batch (phase B1).** Two of today's rollbacks work only for the most recent packet of its packet-number space. A batch holds several packets, so only its last could be rolled back:
- **Write rejection.** `HandleWriteError` undoes a packet that `EMSGSIZE` rejected (`mtu_write.go`), so its retransmittable frames are re-sent at the minimum size and path MTU discovery starts over. Its DATAGRAM frames are dropped, as they are today: their payload and queue accounting were released when the packet was built. It does so only when `nextPN == number+1`. That condition covers every packet carrying one of three descriptors:
  - `Outbound.datagram`: a DATAGRAM frame above the minimum size;
  - `Outbound.baseLarge`: any packet above the 1200-byte minimum on the base path;
  - `Outbound.large`: STREAM data above the minimum on a multipath path.
  These are ordinary full-size packets, nearly all bulk traffic at the default 1280-byte or a discovered larger size, not exceptions. Batching them without a batch-aware rollback would turn an `EMSGSIZE` fallback into removing the connection.
- **ECN.** The ECN fallback rejects a packet's marking with `recovery.Sent.RejectECNMarking`, which also requires `number+1 == s.next`. With two packets of a space built, it refuses to roll back the first, even after the last is corrected, so a batch's ECN retry would either fail or leave recovery's accounting disagreeing with the unmarked packets.

Phase B1 adds range forms of both, each validated to end at the space's next number:
- **Write rejection for a range:** the space's latest packets from a given number to the last. It covers every packet in the range, not only those carrying the three descriptors. A batch's last segment may be shorter than 1200 bytes, where none applies and `RejectLargePacket` refuses today, yet `EMSGSIZE` leaves it unsent with the rest. Such a packet's retransmittable frames are re-queued and its recovery entry removed, with no MTU state to reset. Throughout the range, DATAGRAM frames are dropped rather than re-queued, as a single rejected packet's are today. The path's MTU state is reset once for the range.
- **ECN markings for a range.**

Each gets tests that roll back multi-packet ranges and check recovery, queue and MTU state against single-packet rejection repeated. Among them: a mixed-size range (full-size packets, then a short tail); a range next to a skipped packet number; and a range that doesn't end at the space's next number, which is refused.

Until B1 is in, packets carrying those descriptors are sent on their own. That would leave GSO almost nothing to batch, so B2 waits for B1.

**Scheduling: bursts per connection.** The endpoint's scheduler moves to the next connection after every packet (`nextDatagramInto`'s cursor). With several connections sending, consecutive packets then never share a peer, and batches would hold one packet. The send pass will instead ask the same connection for packets until:
- its burst reaches the batch's limits;
- or the connection has nothing ready, because of pacing, congestion, flow control or no data;
- or a packet breaks the batch.

Only then does it move on. Pacing still governs: a connection the pacer holds back yields no packet, so a burst never exceeds the pacing budget. The send pass's bound of 64 datagrams per turn counts segments, so commands, packets and timers wait no longer than they do now.

**Storage.** The batch buffer belongs to the owner, as `packetStorage` does today. Each packet is sealed straight into it, at the batch's current end. The send pass keeps each packet's `Outbound` descriptor until the batch is written, for error handling and ECN commitment.

**Errors.**
- A batch rejected with `EMSGSIZE` is rolled back as a range (B1): every packet in it, with its MTU and recovery state, as rejecting each alone would have.
- Other failures apply `HandleWriteError`'s handling to the batch as a whole, as each packet's individual send would have.
- `EIO` turns GSO off for that socket, and the batch's packets are sent again one at a time from the batch buffer, before anything else is built. The packets already sent stand. If a later send fails:
  - with `EMSGSIZE`: the failed packet and the unsent rest, still the space's latest, are rolled back as a range (B1);
  - with an ECN rejection: the failed packet and the rest are re-sent without the marking, with their commitments corrected by B1's range ECN rejection, as for a whole batch;
  - with any other error: it applies as it would to the batch.
- The ECN fallback (`writeWithECNFallback`) works per batch: a marking the path rejects is retried without it, for the whole batch, and every packet's commitment is corrected with B1's range rejection.

**Detection.** GSO is on for a `*net.UDPConn` on Linux when `getsockopt(UDP_SEGMENT)` succeeds. It is off for borrowed `PacketConn`s that aren't `*net.UDPConn`, on other platforms, and when an environment variable or option disables it. `ConnectionState.GSO`, listed as missing in API_PARITY.md, reports whether it is in use.

**As built (first slice).** The send pass batches connections with one path, both the base-path builder and the path engine on path zero alone. The path engine is how every connection of an address-aware endpoint, and so every public connection, sends once confirmed (`activateBasePath`). Multipath with several paths, and paths with a migration under way, still send one packet at a time: with several paths, the scheduler could commit a burst's next packet for another path. A burst is tried only when the batch's space has something queued (`moreToSend`), so request-response traffic pays nothing for it. Batch assembly is in `internal/transport/batch_send.go`, and the owner's side in `udp_batch_send.go`. It also differs from the plan above in four ways:
- **Padding.** Stream data is queued in pieces sized for the largest headers a packet could need, so a full packet's size varies by a few bytes: a STREAM frame's offset widens, connection IDs change, an ACK is bundled. That would break GSO's equal segments on nearly every packet. On a GSO socket, a 1-RTT packet within that slack of the packet limit (`fullPacketSlack`, 60 bytes) is padded to the limit, with PADDING placed ahead of the frames so that a last frame with no length field keeps its bytes. That cost about 25 bytes a full packet, on Linux only. Since 2026-12-25 the path engine sizes stream data by the headers its packet will have, so full packets of a plain download carry next to no padding ([MTU.md](MTU.md)).
- **Checkpoints.** Every application packet built outside a batch takes `recovery.Sent.CheckpointBatch`, after any packet-number skip is committed. Whether a packet opens a batch is only known once it's built, and its checkpoint must come from before it.
- **The `EIO` replay.** When a device can't segment, the packets are sent again one at a time. If one of those sends fails, the connection is removed rather than the rest rolled back: earlier datagrams of the batch may be on the wire, and the replay is rare.
- **The switch** is the environment variable `PHOTON_DISABLE_GSO`. `ConnectionState.GSO` is still to come.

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
| B1 | Range rollbacks: write rejection (every packet in the range, including short tails and the `datagram`, `baseLarge` and `large` descriptors) and ECN markings, for a space's latest packets | Recovery and transport tests: a multi-packet range rolled back leaves recovery, the send queue and MTU state as rejecting each packet in turn would; a mixed-size range with a short tail; a range next to a skipped packet number; a range not ending at the space's next number is refused; ECN fallback across several packets. No change to sending yet. |
| B2 | Per-connection bursts and GSO sends | The same suites. New tests: batch keys (a change of path, space, peer, size or ECN marking starts a batch; a short packet ends one); an incompatible packet is declined without committing, and the batch is written first; a due packet-number skip writes the batch first; probes and resets are sent alone; `EMSGSIZE` on a batch rolls back every packet in it; ECN fallback across a batch; `EIO` turns GSO off and resends one at a time, including a replay whose prefix is sent before `EMSGSIZE` (only the rest is rolled back) or an ECN rejection (the rest is re-sent unmarked); DATAGRAM frames in a rejected range are dropped, not re-queued; fairness, with no connection holding the send pass beyond its burst. Droplet scoreboard, including 100 connections. |
| Later | `sendmmsg` across connections | Droplet scoreboard, 100 connections. |

**Success.**
- Linux Bulk and 100-connection rows within 1.5× of quic-go's throughput and CPU per byte.
- Linux RPC no worse.
- macOS rows unchanged.

## Open questions

1. **Batch size.** Settled at 63 KiB, just under the kernel's limit. On a c-4 droplet against 20 KiB, it took the 100-connection row from 123–134 to 144–146 MB/s, and left Bulk (103–107 MB/s) and RPC unchanged. Batches averaged 20–23 packets rather than 12. Two other changes measured no gain, so they weren't kept:
   - topping a stream's short tail frame up with the next write, so a write boundary doesn't end a batch;
   - quic-go's pacing bursts: waking at least 1 ms apart rather than for each packet's worth of tokens.

   Batch size isn't what holds photon back now. A Bulk CPU profile puts receives at 9% and sends at 8%; the rest is the engine's work per packet, from frame parsing and stream prioritisation to per-packet path bookkeeping and map iteration.
2. **Burst fairness.** A burst of one batch per connection per visit is proposed. Servers with many busy connections may want a smaller burst, or `sendmmsg`.
3. **The `recvmmsg` batch.** quic-go uses 8. A larger batch saves system calls under load and costs buffers held per reader.
4. **A switch.** An environment variable alone, as quic-go has, or also a `Config` field to turn GSO off, for debugging or for paths where segmentation misbehaves.
