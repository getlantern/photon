# Performance scoreboard

`interop/scoreboard_benchmark_test.go` compares photon with quic-go like for like. Each scenario runs photon talking to photon and quic-go talking to quic-go over loopback, with both ends in the test process, so CPU, allocation and memory figures cover a client and a server of the same implementation.

Run one process per implementation, with nothing else running:

```
cd interop
go test -run xxx -bench 'Score(Bulk|IdleConns|ManyConns)/photon$'  -benchtime=1x -count=3 .
go test -run xxx -bench 'Score(Handshake|RPC)/photon$' -count=3 .
# the same two with quic-go$
```

| Scenario | What it measures |
|---|---|
| Bulk | One connection downloads 64 MiB, with windows large enough that flow control never limits it: MB/s, process CPU ns per byte, bytes allocated per byte |
| Handshake | Dial, a 1-byte exchange on a stream, close, in sequence: median handshake time, CPU and allocation per handshake, failed dials |
| RPC | A 1 KiB request and response on a new stream of one connection, in sequence: latency, CPU and allocation per call |
| IdleConns | 1000 open connections, each after one exchange: live heap and goroutines per connection (both ends) |
| ManyConns | 100 connections each download 1 MiB at once: aggregate MB/s, CPU ns per byte, bytes allocated per byte |

CPU is the process's user plus system time from `getrusage`. Heap per connection is live heap after two collections. quic-go on macOS occasionally times out a dial under a sustained dial rate, so Handshake reports a median and counts failures, and IdleConns retries a failed dial once and reports it.

## Baseline: macOS, 2026-11-28

Apple M4 Pro, loopback, Go 1.26, photon main at 8cd7b79, quic-go v0.65.0. Medians of three runs.

| Scenario | photon | quic-go | photon vs quic-go |
|---|---|---|---|
| Bulk throughput | 134 MB/s | 144 MB/s | −7% |
| Bulk CPU | 26.7 ns/B | 20.6 ns/B | +30% |
| Bulk allocation | 2.17 B/B | 0.39 B/B | 5.6× |
| Handshake, median | 1.01 ms | 0.67 ms | +50% (photon's `ListenAddr` sends a Retry, a round trip quic-go doesn't) |
| Handshake CPU | 1.77 ms | 1.02 ms | 1.7× |
| Handshake allocation | 1.04 MB, 3244 allocs | 0.25 MB, 2261 allocs | 4.1× bytes |
| RPC latency | 113 µs | 102 µs | +11% |
| RPC CPU | 242 µs | 85 µs | 2.8× |
| RPC allocation | 24 KiB, 246 allocs | 4.7 KiB, 73 allocs | 5.1× bytes |
| Heap per idle connection | 37 KiB | 63 KiB | **−41%** |
| Goroutines per connection | 0.22 | 7.0 | **31× fewer** |
| 100 concurrent connections | 18 MB/s | 131 MB/s | **−86%** |
| 100 concurrent connections, CPU | 79 ns/B | 24 ns/B | 3.3× |

### What the baseline shows

- **photon's per-socket actor wins on memory and goroutines.** One owner goroutine per socket, not several per connection, gives 41% less heap and 31 times fewer goroutines per connection.
- **Concurrency is the largest loss.** Every blocked operation on an endpoint (an accept, a stream read or write, on any connection) waits on one shared notification channel, which the run loop closes after any event. So one packet wakes every waiting goroutine on every connection, and each retries through the run loop. With 100 busy connections, most CPU goes to waking threads: `runtime.pthread_cond_signal` was 87% of a profile with a few hundred connections open, where dials slowed from 3 ms to about 250 ms. Idle connections add to it. A pacing deadline left in the past keeps the run loop iterating, and 50 idle connections used 15% of a core where quic-go's used none. `ServerEndpoint.Deadline` and the send pass also scan every connection on each wakeup.
- **Allocation is 4–6 times quic-go's per byte, handshake and RPC.** The next target after concurrency.
- photon has no batched I/O (`recvmmsg`, `sendmmsg`, GSO). On macOS that costs little; Linux numbers, where GSO matters, come next.
