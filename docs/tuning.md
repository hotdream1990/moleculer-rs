# Tuning a service

What costs CPU in a moleculer-rs service, and how to cut it. Figures are CPU time per request, measured on a
service that answers a call with 12 rows of JSON, over Redis and NATS, on Linux in Docker with the service held to
2 CPUs (median of two runs; a loaded host moves absolute numbers, so read them as ratios). "Moleculer JS" is
Moleculer 0.14 on Node.js 22 doing the same work.

## Pick the runtime for how you deploy

`#[tokio::main]` starts one worker thread per CPU, and a call goes through four or five tasks, so with several
workers each hand-off can wake another thread. That costs CPU. Which runtime is right depends on how you scale.

**Several small instances** (Moleculer's usual way, as with Node.js: one process per core, or containers of 1 to 2
CPUs; the broker balances calls across the instances). Use one thread:

```rust
#[tokio::main(flavor = "current_thread")]
async fn main() -> moleculer_rs::Result<()> { /* ... */ }
```

CPU per request was 1.4 to 2.6 times lower than the multi-thread runtime on 2 CPUs. To use more cores, run more
instances.

**One process that should use all cores**, or handlers that compute a lot: keep the default, and cap it to the CPUs
the process may use (`TOKIO_WORKER_THREADS`, or `worker_threads` on the runtime builder). It serves more per
process, at more CPU per request: on 2 CPUs about 25 percent more database calls per second than one thread, and on
a 14-core machine twice the calls per second of the `list12` test, at 1.4 to 3 times the CPU per request.

An action whose handler answers without waiting is run on the task that read the request, so it costs no task of
its own and no wake-up of another worker. One that computes for more than about 100 microseconds before its first
`.await` goes back to a task of its own, so CPU-heavy actions still spread over the workers.

What to watch on one thread:

- A blocking call stops the whole process: every call and the heartbeats. Use async drivers (such as sqlx), and
  `tokio::task::spawn_blocking` for CPU-heavy or blocking code (`block_in_place` panics on this runtime).
- A `std::sync::Mutex` guard held across an `.await` can deadlock here, where the multi-thread runtime may hide it.
  Use `tokio::sync::Mutex`, or drop the guard before awaiting.
- One thread uses at most one core. At full load, latency rises while other cores sit idle.

## Try mimalloc

Replies are trees of small allocations. A different global allocator changes the cost of building and dropping
them:

```rust
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
```

- With replies of a few KB, mimalloc used 10 to 35 percent less CPU than the system allocator, on Linux (glibc)
  and on macOS alike; the more of the call is building and dropping `Value` trees, the bigger the gain.
- The benchmark in [bench](../bench) sends tiny echo calls, and there glibc's allocator was faster. Measure your
  own service with both.
- On the multi-thread runtime, glibc's allocator also loses time to lock contention when one thread frees what
  another allocated. On Linux with two workers (tiny echo calls, with and without a wait in the handler), jemalloc
  (`tikv-jemallocator`) used 25 to 30 percent less CPU than glibc, and mimalloc did not help there. On one thread
  mimalloc and jemalloc were about equal.

## Build replies without copying

`json!` takes each value by reference, so it copies it: a `String` is cloned, and a `Value` put inside is copied
node by node. [`object!`](https://docs.rs/moleculer-rs/latest/moleculer_rs/macro.object.html) builds the same
object but moves the values in:

```rust
use moleculer_rs::object;

// copies every string, and the whole of `rows`
let slow = json!({ "success": true, "data": rows });

// moves them
let fast = object! { "success": true, "data": rows };
```

- Building 12 database rows with `object!` instead of `json!` cost about 15 percent less CPU per call on Linux
  (about 9 percent with mimalloc). Moving a ready-made 12-row `Value` into the reply instead of wrapping it in `json!` cost
  about 30 percent less (measured on macOS).
- `Option<String>`, numbers, booleans, `Vec<Value>` and nested `object!` all work as values. Use `Value::Null`
  for `null`.
- A handler that returns a `Value` sends it as it is. A handler that returns a typed struct has it converted to a
  `Value` once, which is cheaper than `json!` because no value is cloned first.

## Keep `simd-json` on

The `simd-json` feature, on by default, makes packet encoding and decoding use `sonic-rs` on x86-64 and AArch64.
If you set `default-features = false`, add it back.

## Measure before and after

Compare CPU per request, not only requests per second: a service that is waiting on its clients or its database
shows the same throughput either way. On macOS `sample <pid> 5` while the service is under load shows where the
time goes; on Linux use `perf` or `valgrind --tool=callgrind`.
