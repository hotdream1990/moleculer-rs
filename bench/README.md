# Benchmarks

The same scenarios run against Moleculer (Node.js), NestJS microservices (Node.js) and moleculer-rs, on the same machine, and the harness prints a Markdown table.

```sh
./bench/run.sh                 # needs Rust, Node.js 22+, npm and nats-server
BENCH_SECS=10 ./bench/run.sh   # longer runs (default 5 s)
BENCH_ONLY=moleculer-rs ./bench/run.sh   # measure one subject; the others reuse the newest saved numbers taken
                                         # under the same machine, versions and run length (they run if none)
NATS_URL=nats://host:4222 ./bench/run.sh
./bench/docker.sh              # the same run in Docker: Linux, 4 CPUs, 2 GB of memory
BENCH_CPUS=0-1 ./bench/docker.sh   # two CPUs
```

Each run also saves its raw numbers, with the machine, Node.js, Moleculer, NestJS and rustc versions, to `bench/results/` (not committed).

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

NestJS uses its NATS transport (`ClientProxy.send` to a `@MessagePattern` handler). It has no in-process service bus, so its local call is n/a and its local event is a bare `EventEmitter2` call, shown but not compared.

## Fairness

- All run on one thread: Node.js by nature, Rust on Tokio's current-thread runtime.
- All use the JSON serializer, NATS on localhost, and the code each framework's docs would suggest. The subjects are in `bench/sut/`.
- The Rust subject uses the allocator a production build would pick: mimalloc on macOS, whose system allocator is several times slower, and glibc's on Linux, which measured faster than mimalloc here.
- Results vary with load: run on an idle machine, or with `bench/docker.sh` to keep every subject on the same few CPUs, and compare runs from the same setup only. On macOS and Windows, Docker's CPUs still share the host's cores, so a busy host still adds noise.

## Sample results

Apple M4 Pro (14 cores), macOS 26, Node.js 22.23, Moleculer 0.15.2, NestJS 12.7.2, rustc 1.99, 5 s per run:

| | moleculer-js | NestJS | moleculer-rs | rs vs js | rs vs NestJS |
|---|--:|--:|--:|--:|--:|
| Local call (ops/s) | 5,446,093 | n/a | 7,242,957 | 1.3x | |
| Local event (ops/s) | 1,666,099 | 11,524,352 ¹ | 8,036,813 | 4.8x | |
| Remote call, 1 in flight (req/s) | 15,034 | 12,540 | 18,497 | 1.2x | 1.5x |
| Remote call, 1 in flight, p50 / p99 (µs) | 65 / 94 | 78 / 123 | 53 / 77 | | |
| Remote call, 100 in flight (req/s) | 246,126 | 142,809 | 417,825 | 1.7x | 2.9x |
| Remote call, 100 in flight, p50 / p99 (µs) | 369 / 863 | 610 / 1429 | 236 / 395 | | |
| Server CPU per 10k requests (ms) | 31.5 | 46.8 | 18.2 | 1.7x | 2.6x |
| Server memory idle / under load (MB) | 62.3 / 78.7 | 86.3 / 107.6 | 8.0 / 8.6 | | |
| Startup to ready (ms) | 89.9 | 169.7 | 9.0 | 10.0x | 18.9x |
| Size on disk (MB) | 17.0 | 21.3 | 3.3 | 5.2x | 6.5x |

¹ NestJS has no service bus; this is a bare in-process EventEmitter2 call, without contexts or routing, so it is not compared.
