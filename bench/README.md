# Benchmarks

The same scenarios run against Moleculer (Node.js) and moleculer-rs, on the same machine, and the harness prints a Markdown table.

```sh
./bench/run.sh                 # needs Rust, Node.js 22+, npm and nats-server
BENCH_SECS=10 ./bench/run.sh   # longer runs (default 5 s)
NATS_URL=nats://host:4222 ./bench/run.sh
```

Each run also saves its raw numbers, with the machine, Node.js, Moleculer and rustc versions, to `bench/results/` (not committed).

## What is measured

| Scenario | How |
|---|---|
| Local call | Sequential `call("math.add", { a: 1, b: 2 })` on one broker, for the run length after a 1 s warmup. |
| Local event | Sequential `emit` to one local handler. |
| Remote call | A server node serves `math.add`; a client node of the same framework calls it over NATS with 1 and with 100 requests in flight. Throughput, p50 and p99 latency. |
| Server CPU | CPU time the server process used per 10,000 requests in the 100-in-flight run. |
| Server memory | Resident memory of the server process when idle and after the load. |
| Startup | Time from spawning the process to a started broker with one service (median of 10). |
| Size on disk | The release binary for Rust; `node_modules` for Node.js (Node.js itself not counted). |

## Fairness

- Both sides run on one thread: Node.js by nature, Rust on Tokio's current-thread runtime.
- Both use the JSON serializer, NATS on localhost, and the code each framework's docs would suggest. The subjects are in `bench/sut/`.
- The Rust subject uses mimalloc, which is common in production; the macOS system allocator is several times slower.
- Results vary with load: run on an idle machine and compare runs from the same machine only.

## Sample results

Apple M4 Pro (14 cores), macOS 26, Node.js 22.23, Moleculer 0.15.2, rustc 1.99, 5 s per run:

| | moleculer-js | moleculer-rs | rs vs js |
|---|--:|--:|--:|
| Local call (ops/s) | 4,933,837 | 5,605,683 | 1.1x |
| Local event (ops/s) | 1,590,118 | 4,853,197 | 3.1x |
| Remote call, 1 in flight (req/s) | 13,470 | 14,624 | 1.1x |
| Remote call, 1 in flight, p50 / p99 (µs) | 69 / 150 | 59 / 158 | |
| Remote call, 100 in flight (req/s) | 217,280 | 352,162 | 1.6x |
| Remote call, 100 in flight, p50 / p99 (µs) | 418 / 1126 | 269 / 601 | |
| Server CPU per 10k requests (ms) | 34.3 | 24.3 | 1.4x |
| Server memory idle / under load (MB) | 62.4 / 79.9 | 7.8 / 8.8 | |
| Startup to ready (ms) | 103.3 | 4.5 | 22.9x |
| Size on disk (MB) | 17.0 | 3.1 | 5.5x |
