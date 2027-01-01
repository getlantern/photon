# Performance scoreboard

`interop/scoreboard_benchmark_test.go` compares photon with quic-go like for like. Each scenario runs photon talking to photon and quic-go talking to quic-go over loopback, with both ends in the test process, so CPU, allocation and memory figures cover a client and a server of the same implementation.

Run one process per implementation, with nothing else running:

```
cd interop
go test -run xxx -bench 'Score(Bulk|IdleConns|IdleAfterTransfer|ManyConns)/photon$'  -benchtime=1x -count=3 .
go test -run xxx -bench 'Score(Handshake|RPC)/photon$' -count=3 .
# the same two with quic-go$
```

| Scenario | What it measures |
|---|---|
| Bulk | One connection downloads 64 MiB, with windows large enough that flow control never limits it: MB/s, process CPU ns per byte, bytes allocated per byte |
| Handshake | Dial, a 1-byte exchange on a stream, close, in sequence: median handshake time, CPU and allocation per handshake, failed dials |
| RPC | A 1 KiB request and response on a new stream of one connection, in sequence: latency, CPU and allocation per call |
| IdleConns | 1000 open connections, each after one exchange, held by a server with no goroutines of its own, all checked alive before sampling: live heap and goroutines per connection (both ends) |
| IdleAfterTransfer | The same for 300 connections that each downloaded 1 MiB first. Both wait 3 s before sampling: photon releases what a connection keeps for reuse one to two seconds after its last activity (earlier results sampled IdleConns after 0.5 s) |
| ManyConns | 100 connections each download 1 MiB at once: aggregate MB/s, CPU ns per byte, bytes allocated per byte |

### Profiling one goroutine

Built with the `photonlabels` tag, photon's own goroutines carry pprof labels (`internal/transport/pprof_labels.go`):
- `role`: `owner` (a connection owner's run loop), `reader` (a socket reader) or `writer` (the socket writer);
- `server`: a number per `UDPServer`, the same for its owner, reader and writer.

Without the tag, nothing changes: the label calls are empty functions.

```
cd interop
go test -c -tags photonlabels -o labels.test .
./labels.test -test.run '^$' -test.bench 'ScoreBulk/photon$' -test.benchtime 30x -test.cpu 4 -test.cpuprofile bulk.prof
go tool pprof -tags labels.test bulk.prof     # CPU per role and per server
```

Server numbers depend on how many servers the run made before (a sharded listener makes one per shard), so find them in the profile rather than assuming them. In Bulk, the two servers with the most CPU are the two ends. The sending owner is the one whose top functions include `sendBatch`, the receiving one's `openApplicationPathInto`:

```
for n in $(go tool pprof -tags labels.test bulk.prof 2>/dev/null | sed -n '/server:/,$p' | awk '/: [0-9]+$/ {print $NF}' | head -2); do
  echo "== server $n"
  go tool pprof -tagfocus "server=^$n\$" -tagignore 'role=^(reader|writer)$' -top -cum -nodecount 12 labels.test bulk.prof
done
```

pprof reads a value that parses as a number as a range, so anchor it as a regexp, as above. Each `-tagfocus` or `-tagignore` takes one key, and a comma separates values of that key, not keys.

CPU is the process's user plus system time from `getrusage`. Heap per connection is live heap after two collections. Every exchange closes both directions cleanly (the client sends its request and half-closes, the server reads through EOF before responding), so both implementations can reclaim each stream. quic-go on macOS occasionally times out a dial under a sustained dial rate, so Handshake reports a median and counts failures, and IdleConns retries a failed dial once and reports it.

## 2026-12-12: macOS and Linux

photon `main` at ff3a98b, quic-go v0.65.0. Each ratio is photon over quic-go, measured on one machine. Lower is better except for throughput.

| Row | macOS (M4 Pro, 3 runs, medians) | Linux (DigitalOcean c-4, 5 interleaved rounds, medians) |
|---|---|---|
| Bulk throughput | **1.14×** (130 vs 114 MB/s) | 0.71× (292 vs 413 MB/s) |
| Bulk CPU per byte | **0.70×** | 1.22× |
| Bulk allocation per byte | **0.62×** | 2.1× |
| RPC latency | **0.91×** (61 vs 67 µs) | 1.44× (151 vs 105 µs) |
| RPC CPU | **0.73×** | 1.43× |
| RPC allocations | **0.60×** (54 vs 90) | **0.82×** (54 vs 66) |
| 100 connections, throughput | **1.14×** | 0.85× |
| 100 connections, CPU per byte | **0.94×** | 1.30× |
| Handshake, median | 1.46× | 1.43× |
| Handshake CPU | 1.64× | 1.58× |
| Heap per idle connection | 1.71× | 1.59× |
| Goroutines per idle connection | **0.33×** | **0.33×** |

Since the 2026-11-28 baseline, photon has moved ahead on macOS for bulk, RPC and many connections, but still trails on Linux. [BULK_LINUX.md](../BULK_LINUX.md) records what was tested to find out why for Bulk. CPU per byte correlates with most of the gap, and no single stage was found to own it.

## Baseline: macOS, 2026-11-28

Apple M4 Pro, loopback, Go 1.26, photon main at 8cd7b79, quic-go v0.65.0. Medians of three runs, one process per implementation.

| Scenario | photon | quic-go | photon vs quic-go |
|---|---|---|---|
| Bulk throughput | 115 MB/s | 144 MB/s | −20% |
| Bulk CPU | 21.5 ns/B | 20.6 ns/B | +4% |
| Bulk allocation | 2.07 B/B | 0.39 B/B | 5.3× |
| Handshake, median | 0.97 ms | 0.64 ms | +52% (photon's `ListenAddr` then sent a Retry, a round trip quic-go doesn't; it no longer does) |
| Handshake CPU | 1.72 ms | 0.98 ms | 1.8× |
| Handshake allocation | 1.04 MB, 3274 allocs | 0.26 MB, 2264 allocs | 4.0× bytes |
| RPC (1 KiB each way) latency | 122 µs | 61 µs | 2.0× |
| RPC CPU | 299 µs | 85 µs | 3.5× |
| RPC allocation | 34 KiB, 303 allocs | 5.2 KiB, 90 allocs | 6.5× bytes |
| Heap per idle connection (both ends) | 277 KiB | 65 KiB | 4.2× |
| Goroutines per idle connection (both ends) | 2.0 | 6.0 | **3× fewer** |
| 100 concurrent connections | 18 MB/s | 120 MB/s | −85% |
| 100 concurrent connections, CPU | 77 ns/B | 26 ns/B | 3.0× |

Bulk throughput varies more than the other rows between sessions: photon measured 115–138 MB/s across this day's runs.

### What the baseline shows

- **photon needs fewer goroutines but more heap per connection.**
  - Each `DialAddr` connection gets its own `UDPServer`: a run loop and a socket reader, so 2 goroutines and the reader's 64 KiB receive buffer and packet channel.
  - A listener's connections share one. The idle row counts both ends, so it doesn't yet say what a server-side connection costs alone. That needs a separate measurement.
- **Concurrency is the largest loss.**
  - **Wakeups:** every blocked operation on an endpoint (an accept, a stream read or write, on any connection) waited on one shared notification channel that the run loop closed after any event. One packet woke every waiting goroutine on every connection. With a few hundred connections open, `runtime.pthread_cond_signal` was 87% of a profile, and dials slowed from 3 ms to about 250 ms. #51 keys waits to their connection.
  - **One core per socket:** one run loop does every connection's crypto and `sendmsg`, so a busy listener uses about one core. #50 designs sharded owners.
- **Allocation is 4–6.5 times quic-go's** per byte, per handshake and per RPC, and RPC CPU is 3.5 times. That's the next target after concurrency.
- photon has no batched I/O (`recvmmsg`, `sendmmsg`, GSO). On macOS that costs little. Linux numbers, where GSO matters, come next.
