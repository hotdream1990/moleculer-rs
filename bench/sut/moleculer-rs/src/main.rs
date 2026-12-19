//! Benchmark subject: the moleculer-rs side, driven by `bench/harness.mjs`.
//! Single-threaded runtime, like Node.js. Commands (results are one JSON line):
//!
//! - `startup`: start a local broker, print `ready`, stop.
//! - `local-call <secs>` / `local-emit <secs>`: sequential local calls / events.
//! - `server <nats-url>`: serve `math.add`, print `ready`, run until killed.
//! - `client <nats-url> <secs> <concurrency>`: call `math.add` over NATS.

use std::{
    future::Future,
    time::{Duration, Instant},
};

use moleculer_rs::{nats::Nats, prelude::*};
use tokio::task::JoinSet;

/// mimalloc on macOS, whose system allocator is several times slower. On Linux, glibc's allocator
/// measured faster than mimalloc for this load, so it is kept.
#[cfg(target_os = "macos")]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

const WARMUP: Duration = Duration::from_secs(1);
/// Read the clock once per this many operations, as the JS side does.
const CLOCK_EVERY: u64 = 256;

fn math() -> Service {
    Service::new("math").action(Action::new("add", |ctx: Context| async move {
        let p = &ctx.params;
        Ok(json!(
            p["a"].as_i64().unwrap_or(0) + p["b"].as_i64().unwrap_or(0)
        ))
    }))
}

/// One thread, as Node.js runs. `BENCH_SERVER_THREADS=N` gives the server N Tokio workers instead,
/// for the note in bench/README.md that compares the two runtimes; the clients stay on one thread.
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let workers = std::env::var("BENCH_SERVER_THREADS")
        .ok()
        .and_then(|n| n.parse::<usize>().ok())
        .filter(|_| args.first().is_some_and(|a| a == "server"));
    let mut runtime = match workers {
        Some(n) => {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(n);
            builder
        }
        None => tokio::runtime::Builder::new_current_thread(),
    };
    let runtime = runtime
        .enable_all()
        .build()
        .map_err(|e| Error::server(e.to_string()))?;
    runtime.block_on(run(args))
}

async fn run(args: Vec<String>) -> Result<()> {
    let arg = |i: usize| args.get(i).map_or("", String::as_str);
    let secs = |i: usize| Duration::from_secs_f64(arg(i).parse().unwrap_or(5.0));
    match arg(0) {
        "startup" => startup().await,
        "local-call" => local(secs(1), false).await,
        "local-emit" => local(secs(1), true).await,
        "server" => server(arg(1)).await,
        "client" => client(arg(1), secs(2), arg(3).parse().unwrap_or(1)).await,
        other => Err(Error::client(format!("unknown command '{other}'"), "USAGE")),
    }
}

async fn startup() -> Result<()> {
    let broker = ServiceBroker::builder().service(math()).build();
    broker.start().await?;
    println!("ready");
    broker.stop().await
}

/// Counts sequential operations for `duration`.
async fn count<F, Fut, T>(duration: Duration, mut op: F) -> Result<u64>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let end = Instant::now() + duration;
    let mut ops = 0;
    loop {
        op().await?;
        ops += 1;
        if ops % CLOCK_EVERY == 0 && Instant::now() >= end {
            return Ok(ops);
        }
    }
}

/// The measured call must answer 1 + 2 = 3, so a subject that fails fast cannot look quick.
async fn expect_sum(broker: &ServiceBroker) -> Result<()> {
    let sum = broker.call("math.add", json!({ "a": 1, "b": 2 })).await?;
    match sum == json!(3) {
        true => Ok(()),
        false => Err(Error::server(format!(
            "math.add(1, 2) answered {sum}, expected 3"
        ))),
    }
}

async fn local(duration: Duration, events: bool) -> Result<()> {
    let sink = Service::new("sink").event(Event::new("bench.event", |_| async { Ok(()) }));
    let broker = ServiceBroker::builder()
        .service(math())
        .service(sink)
        .build();
    broker.start().await?;
    if !events {
        expect_sum(&broker).await?;
    }
    let op = || async {
        if events {
            broker.emit("bench.event", json!({ "a": 1 })).await
        } else {
            broker
                .call("math.add", json!({ "a": 1, "b": 2 }))
                .await
                .map(drop)
        }
    };
    count(WARMUP, op).await?;
    let ops = count(duration, op).await?;
    println!("{}", json!({ "ops": ops, "secs": duration.as_secs_f64() }));
    broker.stop().await
}

async fn server(url: &str) -> Result<()> {
    let broker = ServiceBroker::builder()
        .node_id("bench-rs-server")
        .transporter(Nats::new(url))
        .service(math())
        .build();
    broker.start().await?;
    println!("ready");
    std::future::pending().await
}

async fn client(url: &str, duration: Duration, concurrency: usize) -> Result<()> {
    let broker = ServiceBroker::builder()
        .node_id(format!("bench-rs-client-{}", std::process::id()))
        .transporter(Nats::new(url))
        .build();
    broker.start().await?;
    broker
        .wait_for_services(&["math"], Duration::from_secs(10))
        .await?;
    expect_sum(&broker).await?;
    load(&broker, WARMUP, concurrency).await?;
    let mut latencies = load(&broker, duration, concurrency).await?;
    latencies.sort_unstable();
    let pct = |p: f64| latencies[((latencies.len() - 1) as f64 * p) as usize];
    let ops = latencies.len();
    println!(
        "{}",
        json!({
            "ops": ops, "secs": duration.as_secs_f64(),
            "p50": pct(0.5), "p99": pct(0.99), "p999": pct(0.999), "max": pct(1.0),
        })
    );
    broker.stop().await
}

/// `concurrency` loops calling `math.add` for `duration`; returns latencies in µs.
async fn load(broker: &ServiceBroker, duration: Duration, concurrency: usize) -> Result<Vec<u32>> {
    let end = Instant::now() + duration;
    let mut tasks = JoinSet::new();
    for _ in 0..concurrency {
        let broker = broker.clone();
        tasks.spawn(async move {
            let mut latencies = Vec::new();
            while Instant::now() < end {
                let started = Instant::now();
                broker.call("math.add", json!({ "a": 1, "b": 2 })).await?;
                latencies.push(started.elapsed().as_micros() as u32);
            }
            Ok::<_, Error>(latencies)
        });
    }
    let mut all = Vec::new();
    while let Some(done) = tasks.join_next().await {
        all.extend(done.map_err(|err| Error::server(err.to_string()))??);
    }
    Ok(all)
}
