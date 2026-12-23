# What sets RPC latency on Linux

Status: measured 2026-12-22 at `main` c14d382, against quic-go v0.65.0, on a DigitalOcean c-4 droplet (4 vCPUs, Ubuntu 24.04, kernel 6.8). It proposes no change to photon. It records what was tried, so it isn't tried again without a new reason, and a way to measure RPC changes that the usual row can't.

## Summary

The scoreboard's RPC row (a 1 KiB request and response on a new stream, one at a time) takes photon about 128 µs and quic-go about 106.

- **Much of that row is the virtual machine, not either library.** An idle vCPU halts, and waking it costs tens of microseconds, so the row partly rewards avoiding halted CPUs. Two changes that only moved work around made it 10–15% slower there, and no different with the CPUs awake.
- **With the CPUs kept awake, the gap is 17–20 µs** (151 against 134 in one run, 158 against 138 in another), and CPU per request is within 3%.
- **What remains is photon running more code, one step after another,** on its two owner goroutines. It is spread thinly. No step stands out.
- **It isn't worth chasing now.** 20 µs is 0.02% of a request with a 100 ms round trip.

## Where the time goes

A CPU profile over 100,000 requests each, in µs per request, both ends in one process:

| | photon | quic-go |
|---|---|---|
| Connection goroutines, without send system calls | **82** | 54 |
| of which receiving packets | 33.8 (2 packets) | 17.9 (4 packets) |
| ACK processing, within that | 9.7 | 3.6 |
| Decrypting, decoding and recording a packet, against quic-go's unpacking alone | 8.4 | 3.9 |

photon's 27 µs of send system calls run on its owners, and quic-go's on a send goroutine of its own, so both are left out of the first row.

**ACK processing has no single target:** about 25 functions of 0.2–0.5 µs each. The owner's loop (its `select`, deadlines and clock reads) adds about 10 µs over the four turns a request takes.

**Owner time does set latency.** Spinning for a fixed time on each packet received, two per request, 8 rounds:

| Added per request | Latency |
|---|---|
| nothing | 127.8 µs |
| 4 µs | 132.6 |
| 10 µs | 143.7 |

So added work shows up in latency at least one for one, unlike in Bulk, where the two owners overlap. Whether removing work helps as much is likely but untested: it also changes when threads go idle.

## Tried and not kept

Scratch builds, 6 to 8 rounds each on the usual row unless noted, where `main` is 126–130 µs:

| Change | Why it looked promising | RPC latency |
|---|---|---|
| Single packets sent by the socket writer | quic-go sends from a separate goroutine | 148–149 µs |
| Every packet acknowledged at once | quic-go sends an ACK about 13 µs ahead of each reply, which wakes the peer early | 148 µs, CPU +38% |
| Both, quic-go's own pattern (2 rounds, then the scratch stalled) | | 161–169 µs |
| The application's goroutine takes the owner's turn when the owner is parked, and sends | saves a handoff | 147 µs |
| The socket reader does too, for received packets | saves another | 155 µs |
| The owner yields after a receive burst, so a woken application runs at once | it otherwise runs on for about 11 µs | 147 µs |
| The owner writes a turn's last packet after its bookkeeping | that work delays noticing the packet's arrival | 141 µs |

Two of the reasons were misreadings of a trace:
- **The handoff isn't idle time.** The owner is ready about 7 µs before it runs, but the application spends that time finishing its `Write` and `Close`. Running the owner's work inline moved the send only about 2 µs earlier.
- **The early ACK doesn't explain the gap.** It persists, at 9–32%, with pauses of 0.2, 2 and 20 ms between requests.

Earlier notes blamed goroutine wakeups ([WAKEUPS.md](WAKEUPS.md)). That was right for macOS at the time. On Linux now, photon wakes fewer goroutines per request than quic-go.

## Measuring an RPC change

Run it with the CPUs kept awake, alongside the usual row. `scripts/rpc-awake.sh` starts one lowest-priority spinner per CPU (`SCHED_IDLE`, which gives way at once to anything else) and runs a command:

```
sudo scripts/rpc-awake.sh ./interop.test -test.run '^$' -test.bench 'ScoreRPC/photon$'
```

Two runs with the CPUs awake, 6 rounds and then 12. Compare each with its own `main`:

| | Usual row | Awake, run 1 | Awake, run 2 |
|---|---|---|---|
| `main` | 127.8 µs | 151.4 µs | 157.7 µs |
| Yield after a burst | 147.2 | 150.2 | |
| Write the last packet last | 141.1 | 150.4 | |
| Both of those | 151.1 | 154.3 | |
| Single packets sent by the writer | 148–149 | | 180.8 |
| Every packet acknowledged at once | 148 | | 202.2 |
| quic-go | 107.0 | 134.1 | 137.6 |

- **Yielding and writing last cost nothing awake,** so their losses on the usual row came from halted CPUs. The 1–3 µs left between them is too small for 6 rounds to tell from noise.
- **The writer and the early ACKs lose either way,** by 15% and 28% awake. They cost real work: more handoffs, and more packets.
- **The gap to quic-go stays,** at 17–20 µs.
- **To judge a change of a few µs,** interleave many more rounds and compare the spread as well as the median.
- **Everything is slower in absolute terms,** probably because the vCPUs share physical cores with the spinners. Compare only within one column.
- **The usual row still matters.** An idle server really does halt its CPUs. A change should win with them awake, and not lose without.
- The inline-turn variants weren't rerun this way. Run 1 used an earlier version of the script, which is why the two columns aren't merged.

## If this is picked up again

- Start from the owner's per-turn overhead, about 10 µs a request, since every request pays it four times.
- Expect many changes of 1–2 µs, too small to measure one at a time. Judge them together, with the CPUs awake.
