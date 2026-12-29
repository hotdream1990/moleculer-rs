# Benchmarks

The same scenarios run against Moleculer (Node.js), NestJS microservices (Node.js) and moleculer-rs, on the same machine, and the harness prints a Markdown table.

```sh
./bench/run.sh                 # needs Rust, Node.js 22+, npm and nats-server
BENCH_SECS=10 ./bench/run.sh   # longer runs (default 5 s)
BENCH_ONLY=moleculer-rs ./bench/run.sh   # measure one subject; the others reuse the newest saved numbers taken
                                         # under the same machine, versions and run length (they run if none)
NATS_URL=nats://host:4222 ./bench/run.sh
./bench/docker.sh              # the same run in Docker: Linux, the subject on 2 CPUs, six client processes on 6 CPUs,
                               # NATS on 2 CPUs, 2 GB of memory for the subject
BENCH_CPUS=0-3 ./bench/docker.sh   # four CPUs for the subject
BENCH_SHARED=1 ./bench/docker.sh   # subject, clients and NATS all share BENCH_CPUS
BENCH_INFLIGHT=100 ./bench/docker.sh   # calls in flight of the loaded run (default 1000)
```

Each run also saves its raw numbers, with the machine, Node.js, Moleculer, NestJS and rustc versions, to `bench/results/` (not committed).

The serializers have their own run, `./bench/serializers.sh`; what it measures and its results are in [docs/serializers.md](../docs/serializers.md).

## What is measured

| Scenario | How |
|---|---|
| Local call | Sequential `call("math.add", { a: 1, b: 2 })` on one broker, for the run length after a 1 s warmup. |
| Local event | Sequential `emit` to one local handler. |
| Remote call | A server node serves `math.add`; a client node of the same framework calls it over NATS with 1 and with 1000 requests in flight (closed loop: each in-flight call is a loop that awaits its answer). Throughput, p50 and p99 latency. |
| Server CPU | CPU time the server process used per 10,000 requests in the loaded run. |
| CPU use | How busy the subject, the busiest client process and NATS were during the loaded run, in % of one core (Linux). |
| Server memory | Resident memory of the server process when idle and after the load. |
| Startup | Time from spawning the process to a started broker with one service (median of 10). |
| Size | What a host needs to run the subject, as a normal build leaves it. Program and dependencies: the release binary for Rust; for Node.js the production `node_modules` and the program, as the bytes of their files (what a tarball or an image layer holds). Runtime: the Node.js binary (Rust has none, it needs only the C library). Installed in total: the two together. |

NestJS uses its NATS transport (`ClientProxy.send` to a `@MessagePattern` handler). It has no in-process service bus, so its local call is n/a and its local event is a bare `EventEmitter2` call, shown but not compared.

## Fairness

- All run on one thread: Node.js by nature, Rust on Tokio's current-thread runtime.
- All use the JSON serializer, NATS on localhost, and the code each framework's docs would suggest. The subjects are in `bench/sut/`.
- The Rust subject uses the allocator a production build would pick: mimalloc on macOS, whose system allocator is several times slower, and glibc's on Linux, which measured faster than mimalloc here.
- Only the subject is held to 2 CPUs. The load generator (six client processes sharing the calls in flight) and nats-server have CPUs of their own, so they do not take time from the subject or limit the run: the "CPU use" row shows the subject at about 100% of a core, which means the run measures the subject. A client above about 90%, or NATS near its limit, makes the harness print a warning.
- 1000 calls in flight, not 100: with 100 the subject idles on network round trips (about a third of a core) and the numbers hardly change with the CPUs it gets, so they say little about capacity.
- The latency of a closed loop at saturation is mostly queueing, about the calls in flight divided by the throughput. With several clients the p50 and p99 shown are the means of the clients' percentiles.
- NATS used 78% to 86% of a core with NestJS and moleculer-rs (it may use two), so for the fastest subject NATS itself may be near what it gives one connection.
- Size: the Node.js side counts what a normal install holds, so a Node.js program is small (9 to 11 MB with its dependencies) and most of what a host needs is the runtime (116.5 MB, the official Linux binary, with V8 and ICU). Only the binary is counted, not npm or the headers, so this is the least Node.js needs; a custom Node.js build without parts such as ICU is smaller. The Rust binary holds the program, its dependencies and the runtime in 4.8 MB. Nobody ships a Node.js program as one executable, so none is built here. The files are counted in bytes: `du` rounds each of the thousands of small files in `node_modules` up to a 4 KB block and would show 17.4 and 22.2 MB.
- Results vary with load: run on an idle machine, or with `bench/docker.sh` to keep every subject on the same few CPUs, and compare runs from the same setup only. On macOS and Windows, Docker's CPUs still share the host's cores, so a busy host still adds noise.

## Sample results

Linux in Docker on an Apple M4 Pro (14 cores): the subject on 2 CPUs, six client processes on 6 CPUs, NATS on 2 CPUs. Node.js 22.24, Moleculer 0.15.2, NestJS 12.7.2, rustc 1.100.1, 5 s per run, 1000 calls in flight, median of five full runs (the moleculer-rs column was measured again for 0.6.0, with the Node.js columns kept, since those subjects did not change; the local call ranges from 4.3 to 4.8 M ops/s between runs and the local event from 4.8 to 5.3 M; the other figures stay within a few percent):

| | moleculer-js | NestJS | moleculer-rs | rs vs js | rs vs NestJS |
|---|--:|--:|--:|--:|--:|
| Local call (ops/s) | 4,373,709 | n/a | 4,821,709 | 1.1x | |
| Local event (ops/s) | 1,433,446 | 9,551,872 ¹ | 5,101,466 | 3.6x | |
| Remote call, 1 in flight (req/s) | 8,060 | 7,314 | 11,164 | 1.4x | 1.5x |
| Remote call, 1 in flight, p50 / p99 (µs) | 118 / 205 | 128 / 273 | 86 / 119 | | |
| Remote call, 1000 in flight (req/s) | 360,625 | 214,933 | 802,307 | 2.2x | 3.7x |
| Remote call, 1000 in flight, p50 / p99 (µs) | 2,755 / 4,675 | 4,388 / 9,382 | 1,187 / 2,609 | | |
| CPU use in that run: subject / client / NATS (% of one core) | 106 / 48 / 48 | 96 / 84 / 86 | 94 / 24 / 78 | | |
| Server CPU per 10k requests (ms) | 35.2 | 52.9 | 14.2 | 2.5x | 3.7x |
| Server memory idle / under load (MB) | 73.8 / 95.4 | 109.8 / 116.3 | 5.4 / 6.5 | | |
| Startup to ready (ms) | 65.6 | 153.8 | 2.7 | 24.3x | 57.0x |
| Program and dependencies (MB) | 11.2 | 9.2 | 4.9 | 2.3x | 1.9x |
| Runtime to install on the host (MB) | 116.5 | 116.5 | none | | |
| Installed in total (MB) | 127.7 | 125.7 | 4.9 | 25.8x | 25.4x |

¹ NestJS has no service bus; this is a bare in-process EventEmitter2 call, without contexts or routing, so it is not compared.

### One thread or two workers

The Rust server above runs on one thread. The same run with `BENCH_SERVER_THREADS=2` (two Tokio workers on its 2 CPUs; median of five runs):

| moleculer-rs server | one thread | two workers |
|---|--:|--:|
| Remote call, 1000 in flight (req/s) | 802,307 | 591,915 |
| Remote call, 1000 in flight, p50 / p99 (µs) | 1,187 / 2,609 | 1,644 / 3,114 |
| CPU use: subject / NATS (% of one core) | 94 / 78 | 178 / 98 |
| Server CPU per 10k requests (ms) | 14.2 | 36.3 |

An echo call has no work to share, so the second worker only adds hand-offs between threads, and NATS, on its 2 CPUs, runs out first. A handler that waits on a database is different: in the service tests behind [docs/tuning.md](../docs/tuning.md), two workers served about 25 percent more calls per second than one thread, at 1.4 times the CPU per request.
