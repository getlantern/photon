# photon on slow and lossy links

Status: measured 2026-12-22 at `main` c14d382, against quic-go v0.65.0 and Hysteria2 v2.14.0's congestion control. It proposes no change. It records where photon stands on links like a real user's, and what to look at next.

## Summary

- **Loss barely slows photon's sustained transfers.** At 1% loss it keeps about 83% of a 200 Mbit/s link, where quic-go's default congestion control gets under 2%.
- **Hysteria2 is faster on every link tried,** by 4–13% on most. About half of that on the clean link is the 15% margin photon's BBRv3 keeps on purpose. Hysteria2 also takes much more from other traffic.
- **Jitter and loss together are photon's weak spot:** 12–22 Mbit/s of 30, where Hysteria2 gets 27. Either alone is fine. The cause isn't known.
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

**With each library at both ends and default settings,** photon falls further with loss: 169–171 Mbit/s with none, 122–130 at 1%, 76–93 at 5%, and 17–48 on the 200 ms link. quic-go gets 183, 2, 1 and 1. The gap to the table above is unexplained. Default receive windows, which loss fills with data waiting on a gap, are the first thing to check.

## Why Hysteria2 is faster

Hysteria2 uses BBRv1, which allows about twice what the link should hold in flight. Loss makes it cut back only until it recovers. photon uses BBRv3, which remembers: once going too fast has cost packets, it keeps a lasting cap on what it has in flight, near what the link holds, and most of the time stays 15% under that cap to leave room for others.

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

netem's jitter also reorders packets, more than most real mobile links do, so this may overstate the problem. One idea to test first: reordering makes some packets look lost. photon discounts a path's usual loss and reads 2% beyond that as going too fast, so uneven false losses on top of real ones might pass it.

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
- Emulated links aren't real ones. Before tuning for jitter, check a real mobile network.

## What to look at next

1. The mobile link: log each cut to the in-flight cap, with the loss seen and the usual loss photon was discounting.
2. photon at both ends with loss: whether default receive windows are the limit.
3. The start of a connection: the remaining 1 MB gap without loss.
