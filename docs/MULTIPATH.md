# Multipath evidence and remaining work

The extension was published as [RFC 10069](https://www.rfc-editor.org/rfc/rfc10069.html)
in November 2026. Production code was written from draft-21; its assigned values were
compared with the RFC on 2026-11-22 and match (see [standards freshness](REMAINING.md#standards-freshness)).
On 2026-12-04 the RFC's text was diffed against draft-21 (both normalized,
compared sentence by sentence): every change is editorial (punctuation,
capitalization, expanded acronyms such as AEAD and ECN, author details) or
in the IANA section, which now records final assignments and drops the
provisional ones. No requirement was added, removed or reworded, so the dated
draft-21 checks below apply to the RFC unchanged.
This is an evidence inventory, not a completed conformance audit.

**PATH_ABANDON error codes (RFC section 4.2.1).** `internal/wire` names the four
reasons. A requested abandonment (`AbandonPath`, `Path.Close`) sends
APPLICATION_ABANDON_PATH. A path that fails validation, or whose local socket
fails, sends PATH_UNSTABLE_OR_POOR. The reply to the peer's own PATH_ABANDON
sends NO_ERROR, unless the path is above the peer's own limit: the path was
never open, and section 4 has the peer close on a frame naming it, so photon
records the reply as sent without sending it (`TestPathAbandonAbovePeerLimit`).
PATH_RESOURCE_LIMIT_REACHED and NO_CID_AVAILABLE_FOR_PATH have
no sender: photon never abandons a path for those reasons.

**Telling the application.** `Path.Context` and `Conn.PathContext(id)` end when
a path is abandoned, with the reason as their cause: `ErrPathClosed` if the
application closed it, else a `*PathAbandonedError` holding the local failure (a
failed write or validation) or the peer's code (`TestPublicPathContext`, `TestPathContextCause`). When a
network goes away while another works, its path is abandoned for good, so an
application that wants it back opens a new path once the network returns.

| Draft area | Implementation and focused evidence | Limits / remaining gates |
| --- | --- | --- |
| 2.1–2.4: negotiation, parameters, nonce, ACK spaces | `internal/transport/multipath.go`, `path_recovery.go`, `internal/packet`; `TestPathPacketNumberIsolation`, multipath parameter and protection tests; a server doesn't advertise the extension to a client that chose a zero-length CID (`TestMultipathServerZeroLengthClientCID`) | 0-RTT composition and exhaustive parameter combinations require further audit |
| 2.5–2.6: key updates and closure | `path_keyphase_test.go`, `path_pto_test.go`, `path_close_receive_test.go`; shared keys, per-path numbers, largest retained PTO for key/closing retention | Independent adverse-reordering/key-update matrix remains incomplete |
| 3.1: initiation and validation | `path_initiate.go`, `path_validation_multi_test.go`; role restrictions, response affinity, minimum 1200-byte validation, bounded retry | A path can use the other address family when the server has an address there (`TestCrossFamilyPath`: v1/v2, IPv4 handshake to IPv6 path and back, first path abandoned); wildcard sockets learn each datagram's destination from packet info and reply from it (`TestPublicWildcardMultipath`, `TestWildcardRepliesFromReachedAddress`); `Conn.Migrate` moves the primary path to the other family through the server's preferred address there (`TestCrossFamilyMigrate`: v1/v2, with and without multipath, both directions), while additional paths change family by opening a path there |
| 3.2–3.4 and 4: CID, status, abandonment, frames | `path_cids.go`, `path_ids_test.go`, `path_status_send_test.go`, `path_close_test.go`, wire codecs; the peer CID history behind reuse detection evicts retired bindings when full, so a peer can rotate CIDs for the connection's lifetime (`TestPathCIDRotationOutlivesHistory`) | Public configuration is intentionally bounded; no exhaustive section-by-section conformance claim |
| 5.3–5.7: congestion, RTT, scheduling, recovery | `path_recovery.go`, `path_scheduler.go`, `path_pto_test.go`; per-path recovery and congestion control (BBR by default, or NewReno) and available/backup scheduling; data goes to the fastest path with room (see [scheduling over unequal paths](#scheduling-over-unequal-paths)). ECN is per path: each path marks, validates and counts in its own packet number space (`TestMultipathECNAdmission`), and CE feedback in a PATH_ACK reduces only that path's window (`TestMultipathECNCongestion`) | Independent-peer multipath performance and ECN remain open; scheduling is an implementation policy |
| 5.8: per-path MTU | On Linux and macOS, unless `Config.DisablePathMTUDiscovery` is set, each path runs its own size search after validation (`path_mtu.go`, `mtu_search.go`) with black-hole fallback and EMSGSIZE handling; STREAM data resent on a smaller path is split (`TestUnequalMTUConcurrentScheduling`); sizes are remembered by address pair, so a new path or migration on measured addresses probes the known size first (`mtu_pairs.go`); on Linux, a validated ICMP Packet Too Big narrows or shrinks the path's size at once (`mtu_icmp.go`, `TestPacketTooBigFromRouter` through a routed network namespace) | Other platforms don't read ICMP for UDP and probe alone; the routed test needs root, so CI runs the unprivileged parts (see [MTU.md](MTU.md)) |
| 5.9: connection idle behavior | `idle.go`, `path_packet.go`, `path_idle_test.go`, `TestMultipathIdlePTOFloor`; authenticated activity is connection-wide, PTO floor uses retained application paths | Per-path keepalive policy is not supplied by this draft; broader middlebox tests remain open |

The idle PTO policy conservatively uses the largest retained path PTO without
exponential backoff. This prevents a stale primary-path RTT from shortening the
connection timeout while other paths have longer feedback times. The negotiated
idle timeout still takes precedence when larger, and zero on both endpoints
continues to disable idle expiry.

[Picoquic fixtures](../interop/picoquic/README.md) document pinned independent
v1/v2 negotiation, path opening, abandonment, stream transfer and selected loss
cases in both roles, plus migration in our-client role. Those are historical
results; the default external binary paths were absent during this review, so
no fresh Picoquic run is claimed. Reverse-role migration, arbitrary loss/reordering,
and performance superiority are unverified.

The older `PLAN.md` milestone prose is historical. Use this inventory, the
endpoint guides and `PROGRESS.md` for newer implementation evidence, and inspect
the code/tests before relying on any status statement.


## Scheduling over unequal paths

`BenchmarkMultipathAggregate` (interop) downloads 16 MiB between two photon
endpoints over one or two emulated links (`wanLink`: rate, one-way delay,
drop-tail queue, random loss), once with 32 MiB connection and 16 MiB stream
receive windows and once with the defaults. The links: fast 5 MB/s, 20 ms RTT; slow 2.5 MB/s, 80 ms; bad
0.5 MB/s, 300 ms; lossy as slow with 1% loss.

Data is bound to a path only when a packet is built:
- **Enqueue:** new STREAM and DATAGRAM frames queue on the validated path
  with the lowest smoothed RTT, available paths before backups
  (`applicationEnqueuePath`). That average leaves out a path's first sample if
  the second is lower, and the peer's ACK delay (`recovery.RTT.Rank`): the first
  is often far too high, and a path judged slow by it would get no data to
  correct it with. For a second sample, a PING follows validation.
- **Scheduling:** paths are offered output fastest first within each
  preference group. Once faster ones produce no packet, held by their
  congestion window or pacing, an idle validated slower path borrows from
  their queues (`nextSharedPathData`).
- **Loss:** a path's lost STREAM data is queued again on the path new data
  goes to (`requeuePathLoss`), so a slow or lossy path's repairs don't wait
  for it.
- **Silent paths:** a network can stop carrying packets without any error.
  After two PTOs in a row unanswered on a path, while another answers, what
  the path was carrying is queued on the other, STREAM data and control
  frames alike (`rescueSilentPaths`), and so is all new output. A late ACK
  of the original still completes the data, but only the loss of the new
  copy queues it again. The path's PTO probes become PINGs. It still sends
  its own validation frames, and ACKs prefer the path their packets came in
  on. An ACK of a packet not yet declared lost brings the path back. With every path
  silent all are used as before, and the first to answer, or to open, takes
  over what the others had.
  A client that only receives on a path has nothing in flight there to go
  unanswered, and no write to fail. So once a path that was bringing data has
  brought none for three PTOs while another brings some, it sends one PING
  (`notePathData`). And data that comes in on a silent path has it probed at
  once, not up to 15 seconds later, so that what we send can use it again.
  Only its own PTOs probe a silent path. Beside one that answers they back off
  to 15 seconds and no further (`MaxBesidePTO`), a departure from RFC 9002
  section 6.2.1: doubling without limit, a network back after an outage could
  go unused for about as long again. A path whose own PTO is over 3.75 seconds
  waits four of them. What an avoided path sent more than 15 seconds ago is no
  longer tracked, but for its last 16 packets (`dropStale`): a long outage's
  probes would fill the ledger. So a late ACK of an older one doesn't bring the
  path back. Nor does such a path search for a larger packet size.
- **Receive windows** grow against the largest sampled path RTT
  (`growReceiveWindows`): the window must cover what is in flight there.
- **Tail reinjection:** once no path has anything else to send, a faster
  path with room resends STREAM data a slower one still has in flight
  (`nextReinjectedData`), oldest first, each packet once per faster path,
  skipping data declared lost (already queued again) and data whose original would
  arrive before the copy (sent time plus half the slower path's smoothed
  RTT, against now plus half the faster one's). Whichever copy is
  acknowledged first completes the data; the first loss of either queues
  nothing, the other being in flight, and the second queues it again. A
  path abandoned with a copy loses it: what it moves to a survivor is
  queued afresh. Limits: data has at most two copies in flight (one already
  reinjected isn't reinjected again while both are; once one is lost, an
  even faster path may reinject the survivor), from a path with an RTT
  sample; a packet larger than the faster path's payload limit (a
  larger confirmed MTU on the slower path) isn't split, so isn't
  reinjected; a packet judged about to arrive isn't reconsidered if the
  slower path's RTT later rises. "Nothing else to send" is also the end of
  each burst, so request/response traffic reinjects a response's tail when
  a slower path carried part of it, which happens only while the faster
  path was held by its congestion window or pacing.

Until 2026-12-05 writes were assigned to paths round robin, and windows grew
against the fastest path's RTT. Medians of 3 interleaved runs, MB/s:

| Case | Default windows: before | after | 32/16 MiB windows: before | after |
|---|---:|---:|---:|---:|
| fast alone | 4.79 | 4.78 | 4.79 | 4.78 |
| fast+slow | 6.04 | 6.69 | 6.84 | 6.70 |
| slow+fast (handshake on slow) | 4.91 | 6.15 | 6.77 | 6.64 |
| fast+bad | 2.07 | 4.41 | 3.49 | 4.73 |
| fast+lossy | 3.82 | 6.38 | 6.78 | 6.60 |
| twin+twin (2 × 2.5 MB/s, 20 ms) | 4.81 | 4.79 | 4.81 | 4.78 |

Tail reinjection, 2026-12-07, against `main` 96876d5 (medians of 3
interleaved runs, MB/s):

| Case | Default windows: before | after | 32/16 MiB windows: before | after |
|---|---:|---:|---:|---:|
| fast alone | 4.78 | 4.78 | 4.78 | 4.78 |
| fast+slow | 6.60 | 6.70 | 6.70 | 6.73 |
| slow+fast | 6.20 | 6.38 | 6.67 | 6.73 |
| fast+bad | 4.40 | 4.69 | 4.80 | 5.00 |
| fast+lossy | 6.32 | 6.53 | 6.57 | 6.62 |
| twin+twin | 4.79 | 4.80 | 4.80 | 4.80 |

fast+bad gains 7% and 4%, and default-window fast+lossy and slow+fast about
3%; the rest is within run-to-run noise. With large windows fast+bad now
finishes ahead of the fast path alone; with the default ones it stays 2% behind, probably because the bad path's late
data holds the receive window shut while new data waits (not traced). A first version without the
arrival test and the first-loss rule cost fast+slow 2% with default windows,
resending data that would have arrived anyway.

Round robin to RTT order, 2026-12-05: a bad path no longer halves the transfer. With default windows, fast+slow
reaches 95% of the two links' single-path rates summed (4.78 + 2.28 MB/s),
and slow+fast 87%. With windows large
enough to hide reordering, round robin aggregated about 2% better; a slower
path now waits until a faster one is limited. fast+bad stayed 1–8% below the
fast path alone: data the bad path took near the end still arrived last,
which tail reinjection, above, addresses.
Both endpoints are this implementation, on loopback with emulated links.

```sh
cd interop && go test -run '^$' -bench '^BenchmarkMultipathAggregate$' -benchtime=1x
```

## Connection keepalive after path-zero abandonment

`TestPublicKeepAlive` now includes real-UDP v1/v2 cases with negotiated multipath,
a validated path on a distinct client socket, and public abandonment of path zero.
Only one endpoint enables keepalive (client and server roles are both covered).
With MTU discovery disabled, each pair survives 3.5 seconds without application
traffic despite a one-second advertised idle timeout, then transfers exact bytes
and FIN in both directions. All four multipath cases and the four base-path
controls pass under race instrumentation; root vet passes.

These cases use two copies of this implementation. They do not independently
validate draft interoperability or prove maintenance of every idle path's NAT
binding. Independent-peer multipath keepalive and injected keepalive loss remain
outstanding.

Keepalive admission also has a v1/v2 regression for queued frames on a path held
by local migration or not yet validated. Such queues no longer suppress PING
admission on another eligible empty path. The fixture preserves the blocked
queue and authenticates output on the selected path; it is a synthetic selection
test. Full root race tests and the independent basic/migration keepalive gates
pass after the change.

## Draft-21 control-frame audit: 2026-09-30

The [current IETF record](https://datatracker.ietf.org/doc/draft-ietf-quic-multipath/)
still identifies revision 21, and the [RFC Editor queue](https://queue.rfc-editor.org/)
shows first-editor work. No newer revision or published RFC was found in this
check. The code points in `internal/wire/multipath_frames.go` match draft-21
section 4; final publication still requires revalidation.

| Clause | Reviewed implementation | Additional evidence |
| --- | --- | --- |
| §4: reject out-of-limit path IDs | `path_cids.go`, `path_control.go`, `path_lifecycle.go`, `path_recovery.go` | `TestMultipathControlLimitsBothVersions`: protected v1/v2 packets covering ACK/ACK_ECN, abandon, both status types, new/retire CID, blocked paths/CIDs |
| §4.6: invalid MAX_PATH_ID; non-increasing frames ignored | `updatePeerMaximum` compares the initial peer maximum and the 32-bit bound | Same new test checks below-initial and 2^32 values; existing CID/control ordering tests cover reordering and the maximum valid value |
| §§3.2.1, 4.6–4.8 (added 2026-12-08): raising the limit, BLOCKED frames | `path_limits.go`: each abandoned ID whose state is gone raises the local maximum by one, sent as MAX_PATH_ID, keeping the open IDs at the path capacity, below the tombstone limit and within the lifetime CID budget (for photon's own CIDs, every value of the CID's length, from a non-repeating stream: 65,536 at two bytes, 2^32 at the default four, effectively unbounded at eight; 4,096 issued CIDs, about four a path, with an application's generator); initiating a higher ID abandons skipped unused IDs (§3.4), retried when the send buffer is full; work a full send buffer defers is retried on the next ACK; CIDs are issued for each ID both maxima allow, including after the peer's MAX_PATH_ID or PATH_CIDS_BLOCKED; a client `OpenPath` waits above a maximum or without CIDs and sends PATHS_BLOCKED or PATH_CIDS_BLOCKED once per limit | `TestPublicMultipathPathIDsRotate` opens and closes five paths in turn, IDs 1, 3, 5, 7 and 9, so each initiation also abandons the ID it skips; `TestPathLimitTarget`, `TestRefreshPathLimitsSendsMaxPathID`, `TestMaxPathIDAdvertisesNewPaths`, `TestAnswerPathCIDsBlocked`, `TestOpenPathBlockedFrames`, `TestPathLimitWithinCIDBudget` (budget spent through the stream's counter), `TestInitiationAbandonsSkippedPaths`, `TestInitiationAbandonsSkippedAtOnce`, `TestDeferredPathLimitRetriedOnACK`, `TestDeferredAdvertisementFlagged` |
| §§3.4.3/4: ignore frames for disposed paths | Retained tombstones checked before per-path allocation/ACK dispatch | `TestDisposedPathControlIgnored`: both versions, ACK/ACK_ECN (including unsent numbers), new/retire CID, both status types, blocked CID and repeated abandonment; no resurrected path/CID history/output charge |
| §§3.4/3.4.3: retain state before disposal | `receiveAbandon`, `collectAbandoned`, `receiveACK` | Existing retention tests; the new test explicitly disposes after both abandonment directions and three supplied PTOs |

Abandoned-but-retained paths can still process late ACKs; silently ignoring ACKs
is required once that path state is disposed. This distinction avoids incorrectly
changing working retained-state recovery during the audit. New protected-frame
gates pass under race (1.445s), and transport vet passes. No production fix was
required. These are synthetic own-engine packet tests, not independent multipath
interop, and they do not complete the draft's normative audit.
