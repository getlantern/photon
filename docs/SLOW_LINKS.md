# photon on slow and lossy links

Status: measured 2026-12-22 at `main` c14d382, against quic-go v0.65.0 and Hysteria2 v2.14.0's congestion control. It records where photon stands on links like a real user's, and what to look at next. The jitter fix under "The mobile link" came after, so the other tables predate it.

## Summary

- **Loss barely slows photon's sustained transfers.** At 1% loss it keeps about 83% of a 200 Mbit/s link, where quic-go's default congestion control gets under 2%.
- **Hysteria2 is faster on every link tried,** by 4–13% on most. About half of that on the clean link is the 15% margin photon's BBRv3 keeps on purpose. Hysteria2 also takes much more from other traffic.
- **Jitter and loss together were photon's weak spot:** 12–22 Mbit/s of 30, where Hysteria2 gets 27. photon took jitter for a queue, so it never learned the link's random loss. With that fixed it gets about 23, and on a rougher link about 22 instead of 7.
- **New connections took a round trip longer than quic-go's,** since `Dial` waited for confirmation. #207 fixes that. The fetch times below predate it.

## Sustained speed

One flow, Mbit/s, sent to a quic-go receiver with large windows by `pathbench`. Two 8-second runs each, both shown where they differ:

| Link | photon | Hysteria2 | quic-go |
|---|---|---|---|
| 200 Mbit/s, 100 ms, no loss | 167 | 189 | failed (1) |
| same, 0.1% loss | 165–166 | 189 | 8–12 |
| same, 1% loss | 167–170 | 181 | 2 |
| same, 5% loss | 164–168 | 174–175 | 1 |
| same, bursty loss | 166 | 177–178 | 1–2 |
| 100 Mbit/s, 200 ms, 2% loss | 81–84 | 91–93 | 1 |
| 30 Mbit/s, 80 ms ± 8, 1% loss ("mobile") | 15–19 | 27 | 2 |
| 50 Mbit/s, 100 ms, 48-packet buffer | 4 | 5 | 5 |
| 20 Mbit/s, 60 ms, very deep buffer | 14 (61 ms) | 18 (80–90 ms) | 19 (179 ms) |

(1) quic-go's receiver closed the connection with "too many gaps in received data" both times. With its default windows it got 183 Mbit/s.

The deep-buffer row shows the round-trip time each one caused in brackets. photon is slowest there and adds almost no delay, and quic-go triples it.

**With each library at both ends and default settings,** photon falls further with loss: 169–171 Mbit/s with none, 122–130 at 1%, 76–93 at 5%, and 17–48 on the 200 ms link. quic-go gets 183, 2, 1 and 1. Receive windows explain the gap: see "Receive windows under loss".

## Receive windows under loss

A lost packet holds back everything after it until it is sent again, a round trip or more later. To keep the sender going meanwhile, the receiver's window must hold that data too: several times what the link has in flight when some packets are lost twice.

photon's window starts at 512 KiB and may double up to 6 MiB, but it doubled only when the application read half of it within two round trips. Loss holds those reads up, so the window grew slowest when it was needed most: over 5–10 seconds, and in one run to only 2 MiB. Started at 16 MiB instead, the same link gave 170–172 Mbit/s at 5% loss in all six runs.

**The fix:** a window now also doubles when gaps held up half of it while the application waited: a stream's window for its own gaps, the connection's for those of all its streams. Data the application is slow to read doesn't count. The limits are unchanged.

photon at both ends on one droplet, the link emulated between network namespaces, before and after side by side, 6 runs each. Median Mbit/s and range:

| Link | Streams | before | after |
|---|---|---|---|
| 200 Mbit/s, 100 ms, 5% loss | 1 | 62 (41–78) | 104 (100–108) |
| same | 4 | 132 (22–153) | 160 (142–172) |
| 200 Mbit/s, 100 ms, 1% loss | 4 | 164 (160–169) | 167 (166–168) |
| 100 Mbit/s, 200 ms, 2% loss | 1 | 30 (10–46) | 58 (54–61) |

With an earlier version of the fix, one stream stayed at 179 without loss, and at about 115 with 1% loss.

**Growing during the gap (2026-12-25):** a read was still what let a window grow, and no read succeeds while a gap is open, so the larger window came after the stall it was meant to prevent. Now a window also doubles, and the credit goes out, as soon as data waiting behind gaps fills a quarter of it. It does so again only once the application has read a quarter of the new window: without a limit, a sender that never filled a gap could make a connection buffer 15 MiB that nobody had read, rather than 1.5. The connection's growth when a gap closes, above, now needs those reads too: a tiny gap closing in one stream could set it off for what an open gap held up in another. Median ms for a 5 MB download on a new connection, side by side (20 downloads each in the first and third rows, 7 in the others):

| Link | before | after | quic-go v0.65.0 |
|---|---|---|---|
| 100 Mbit/s, 100 ms, 1% loss | 1626 | 1256 | not run |
| 100 Mbit/s, 40 ms, 450-packet buffer | 731 | 674 | 677 |
| 100 Mbit/s, 40 ms, 600-packet buffer | 691 | 644 | 623 |
| 200 Mbit/s, 20 ms, 700-packet buffer | 332 | 323 | 312 |

Letting a window double as often as the gap's data allowed was at most about 4% faster, on the link with loss.

What remains for one stream is the 6 MiB limit. With limits of 16 and 40 MiB, an earlier version of the fix got 178 at 1% loss, 166 at 5% and 76 on the 200 ms link. That took the receiving process's peak memory from about 30 MB to 50 with one connection, and each busy connection could use as much more, so it isn't the default.

Now and then a run at 5% loss got a third of the usual speed or less. That was BBR, not the window: see the next section.

## Runs that start slowly under loss

On the 200 Mbit/s, 100 ms link with 5% loss, about one run in ten stayed at 9–50 Mbit/s for all of its 8 s. Traces showed two causes.

**BBR left Startup too early.** Loss ends Startup when a queue is behind it, which BBR told from the RTT. But that RTT included the time the receiver held the ACK back, up to 25 ms when few packets arrive, as when lost packets leave the sender short of window. The bad exits were on ACKs held 15–19 ms. A few came from the other rule, over 17% lost, on samples so small that chance gave it. BBR now takes the held time, up to 25 ms, off the RTT when it looks for a queue, and allows for chance in small samples. It can do that only when the ACK's delay is about the packet whose RTT it has, so with data going both ways some held ACKs still look like a queue.

**It couldn't climb back.** A probe for more bandwidth ends when loss passes the path's usual rate by 2%. With some 140 packets in flight, 5% random loss often does that by chance. Probes now get the allowance for chance that the short-term bounds had, unless the RTT shows a queue.

Main and the fix side by side, each run measured for 4 s after 3 s:

| | runs each | median | mean | lowest | runs under 50 Mbit/s |
|---|---|---|---|---|---|
| one stream, before | 40 | 104 | 100 | 10 | 1 |
| one stream, after | 40 | 100 | 102 | 93 | 0 |
| four streams, before | 32 | 158 | 145 | 3 | 2 |
| four streams, after | 32 | 154 | 147 | 110 | 0 |

The slow runs go, and the mean stays about the same. The typical run may cost a little: with four streams, the median was 2–3% lower here and in an earlier batch of 32. In three earlier batches of 40 with one stream, main had 3 to 5 runs under 60 Mbit/s and versions of the fix none, with medians 1–3% higher. Without loss both give 179.

It mostly fixes slow runs on a link with 10 ms of jitter and 1% loss too: 4 of 40 were under 80 Mbit/s before, and 1 of 104 after.

In simulation, sharing with NewReno is unchanged, and so is Startup on links without random loss. The costs are at buffers of a tenth of the bandwidth-delay product or less, too small to show a queue. With 3% random loss, the first 3 s drop 6.8% of packets, from 5.2%. Two BBR flows sharing such a buffer lose 0.4%, from 0.3%, without random loss, and 4.0%, from 3.3%, with 3% of it. The worst of 16 runs lost 5.1%, from 3.5%. From 0.3 of the product up, median loss is the same.

## Links under 100 Mbit/s

Until 2026-12-24 photon sent well below the rate BBR asked for, most of all on slow links, even without loss or jitter. The pacer let 1 ms of credit build up at most. A packet that has to wait goes when a timer fires, often a millisecond or more late, and the rest of the time it waited earned nothing. The pacer now credits up to 2 ms of waiting, and at most twice the usual burst. The burst after an idle time is still 1 ms, and credit doesn't outlast a cut in the rate.

Median Mbit/s over 3 s, after 2 s, on clean links with a 40 ms RTT, each library at both ends. 4 runs each, and 3 of quic-go:

| Link | before | after | quic-go v0.65.0 |
|---|---|---|---|
| 20 | 11 | 18 | 19 |
| 30 | 20 | 28 | 29 |
| 50 | 39 | 46 | 48 |
| 100 | 86 | 92 | 95 |
| 200 | 183 | 185 | 190 |

With loss, 6 runs each (8 in the last row), and 3 of quic-go. "Bursts" holds packets and releases them every 10-40 ms (5-15 ms at 50 Mbit/s), as a radio link does:

| Link | before | after | quic-go |
|---|---|---|---|
| 30 Mbit/s, 2% loss | 20 | 27 | 3 |
| 30 Mbit/s, bursts, 2% loss | 18 | 25 | 2 |
| 50 Mbit/s, bursts, 1% loss | 40 | 46 | 3 |
| 30 Mbit/s, 50 ms ± 15 a packet, 2% loss | 16 | 18 | 2 |

The photon figures for links under 100 Mbit/s elsewhere in this document predate this.

The last row is still photon's weakest, but the emulation is harsher than a radio link: it draws a delay for each packet and keeps them in order, so at thousands of packets a second all wait for the slowest, and the RTT stays well above its lowest. That looks the same as another flow's standing queue.

## Short downloads on a new connection

photon's handshake and first byte take as long as quic-go's, but it then gained speed more slowly, for two reasons:

- BBR's Startup paces at 2.77 times the bandwidth it has measured, and while each round doubles what it sends, that measurement is about a round behind. quic-go paces slow start at two windows a round trip. Since 2026-12-24 photon paces Startup at least that fast until the first congestion.
- The receive window grew once half of it was consumed within two round trips. Counted from the first byte, that includes the slow first rounds, so the sender stalled at 768 KiB. Now it is judged after a quarter, at the same rate, unless it came as a burst.

Median ms from dialing to the last byte, 7 downloads each, before / after / quic-go v0.65.0:

| Link | 100 KB | 1 MB | 5 MB |
|---|---|---|---|
| 100 Mbit/s, 100 ms, 1 BDP buffer | 357 / 348 / 341 | 746 / 665 / 662 | 1163 / 1108 / 1127 |
| 50 Mbit/s, 200 ms, 0.6 BDP | 708 / 688 / 676 | 1476 / 1324 / 1317 | 2299 / 2207 / 2158 |
| 100 Mbit/s, 40 ms, 0.8 BDP | 147 / 142 / 140 | 311 / 286 / 278 | 689 / 696 / 623 |
| 100 Mbit/s, 40 ms, 0.2 BDP | 146 / 142 / 140 | 310 / 332 / 279 | 767 / 735 / 679 |
| 30 Mbit/s, 40 ms, 1.2 BDP | 147 / 144 / 141 | 457 / 438 / 416 | 1624 / 1619 / 1537 |
| 30 Mbit/s, 40 ms, 0.1 BDP | 148 / 145 / 142 | 483 / 517 / 468 | 2011 / 2108 / 1783 |

The cost is in the smallest buffers, which the faster start overflows sooner. 5 MB still takes photon about 8% longer than quic-go on average. After Startup overflows a small buffer, photon cruises below the link's rate, while quic-go keeps the buffer full and loses several times as many packets.

Part of that was the 15% BBR leaves for other flows, which left about one BDP in flight, so any ACK delay idled the link. Since 2026-12-25 a new connection leaves it only once something shows that others may be there: a packet sent after Startup is lost or ECN-marked, congestion persists, or the path's rate rises enough to restart Startup. 5 MB over 30 Mbit/s and 40 ms, mean of 40 downloads, before / after: 2338 / 2249 ms with a 90-packet limit in netem, 1945 / 1850 with 110, 1702 / 1604 with 130. Leaving no room at all closes the gap to quic-go there, but another flow then gets 8.5 Mbit/s on average instead of 12.

Behind a policer, the faster start also raises what photon briefly takes for random loss. In the simulator, at 10 Mbit/s and 50 ms, that peaks near 14% (7% before) and is gone within about 1.5 s. Loss over the first 5 s and over the whole minute is still lower than before.

A connection that Careful Resume has jumped keeps the old pacing, since the jump's own rate is part of its design. With a small jump it can start more slowly than a new connection.

## Why Hysteria2 is faster

Hysteria2 uses BBRv1, which allows about twice what the link should hold in flight. Loss makes it cut back only until it recovers. photon uses BBRv3, which remembers: once going too fast has cost packets, it keeps a lasting cap on what it has in flight, near what the link holds, and most of the time stays 15% under that cap to leave room for others. (Since 2026-12-25 a new connection uses the whole cap until the first sign that others may be there, usually the loss of a packet sent after Startup.)

Turning that 15% off (a scratch build), in Mbit/s:

| Link | photon | without the 15% | Hysteria2 |
|---|---|---|---|
| 200 Mbit/s, 100 ms, no loss | 167 | 179 | 189 |
| same, from 20 s to 40 s, one run | 167 | 179 | 186 |

It's a trade, not a free gain. Two flows sharing 50 Mbit/s at 40 ms with a 200-packet buffer, each measured over 20 s, twice:

| Sharing with | photon | without the 15% | Hysteria2 |
|---|---|---|---|
| quic-go's default | 26–31, leaving it 14–18 | 44, leaving it 1 | 43, leaving it 4 |
| Hysteria2 | 5, leaving it 42 | 9–11, leaving it 36–38 | not run |

photon is the only one that shares with ordinary traffic, and it gets about a tenth of the link next to Hysteria2.

## The mobile link

The same link with one thing taken away at a time, 12-second runs, twice each:

| 30 Mbit/s, 80 ms | photon | without the 15% | Hysteria2 |
|---|---|---|---|
| ± 8 ms jitter and 1% loss | 12, 22 | 21, 23 | 27 |
| loss only | 26–27 | 26–27 | 28 |
| jitter only | 25–26 | 26 | 28 |

**The cause:** photon discounts the loss a path shows when there is no queue, and it judged that by round trips close to the path's lowest. Jitter puts nearly every round above that. In one traced run, 22 of 233 quiet rounds counted, so the usual loss stayed at zero for most of it and each loss cut the sending rate. Packet reordering, the first suspect, wasn't involved: with a rate limit, netem keeps packets in order.

**The fix:** once eight quiet rounds in a row look queued, photon allows for the round's own spread of round trips, and for losses that come below the round's average rather than at a queue's peak (`queued` in `internal/recovery/bbr_loss_baseline.go`).

Measured on one droplet, with the link emulated between two network namespaces and up to six links running at once. Median Mbit/s and range, 12 seconds a run:

| 30 Mbit/s link | before | after | Hysteria2 |
|---|---|---|---|
| 80 ms ± 8, 1% loss | 21.4 (13–23) | 23.3 (22–25) | 27.6 (27–28) |
| 50 ms ± 15, 2% loss | 7.0 (2–14) | 22.5 (11–23) | 23–24 (19–27) |

Before and after ran side by side, 8 runs each. Hysteria2's are from earlier batches, 6 and 8 runs. Earlier versions of the fix varied more: in one set of 18 runs on the rougher link, 5 got only 5–11.

quic-go's share beside photon showed no clear change: 8.4 before and 7.8 after of 30 Mbit/s with jitter alone, 4 runs each. On a steady 50 Mbit/s link with a 200-packet buffer, two batches of 4 with earlier versions gave 15.2 and 18.5 before, and 17.2 and 17.4 after.

It still takes time to learn the loss. The allowance waits for eight refused rounds in a row, and the loss needs four rounds that count, so with none counted before then that is twelve. The slowest run on the rougher link, at 11, may be one that learned late. Applying the allowance from the first round learned faster on some links, but behind a router that drops early (RED) it took such drops for random loss, and in simulation cut an ECN flow's share beside photon from 28% to 25%. A small cost of that kind remains: in the worst of four simulated RED links, eight NewReno flows together went from 66% of the link to 62%, and on the other three lost at most half a point.

## Fetching on a new connection

Handshake included, each library at both ends, default settings. Median and 90th percentile of 32, in ms, before #207:

| Link | Size | photon | quic-go |
|---|---|---|---|
| no loss | 100 KB | 460 / 461 | **342** / 344 |
| | 1 MB | 882 / 889 | **665** / 666 |
| 1% loss | 100 KB | 460 / 548 | **414** / 452 |
| | 1 MB | **1,056** / 1,141 | 2,884 / 4,198 |
| 5% loss | 100 KB | 566 / 846 | **518** / 653 |
| | 1 MB | **1,232** / 1,492 | 8,776 / 10,548 |
| 200 ms, 2% loss | 100 KB | 1,062 / 1,516 | **848** / 1,037 |
| | 1 MB | **2,210** / 2,331 | 10,000 / 12,373 |
| mobile | 100 KB | 418 / 501 | **330** / 446 |
| | 1 MB | **1,112** / 1,207 | 2,575 / 4,098 |

#207 takes about 100 ms off each photon time on the 100 ms link: over an emulated 100 ms round trip on one machine, 100 KB went from 458 ms to 358 and 1 MB from 880 to 779, against quic-go's 341 and 662. The rest of the 1 MB gap is still open.

## Method and limits

- Two DigitalOcean c-4 droplets on a private network. The link is netem on the client's incoming traffic, through an ifb device, so delay, rate and loss apply to the data direction only, per packet.
- Loss is per packet only if nothing merges packets before netem sees them. Here the kernel would merge UDP only for a socket that asks for it (UDP_GRO), since `rx-udp-gro-forwarding` and `rx-gro-list` are off. quic-go, the receiver in the sustained tests, never asks, and photon's client ran with `PHOTON_DISABLE_GRO=1`. The sender's kernel splits its batches, since the network card has no UDP segmentation (`tx-udp-segmentation: off [fixed]`). These settings were read after the runs, on the sending droplet, which has the same image and size as the receiver.
- Two runs a row, except where marked, is enough for the large differences here, not for a few percent. The mobile rows vary the most.
- Emulated links aren't real ones. The jitter fix hasn't been tried on a real mobile network.

## What to look at next

1. A real mobile network, before and after the jitter fix.
2. Whether the default receive window limit, 6 MiB a stream, should be higher.
3. The start of a connection: the remaining 1 MB gap without loss.
