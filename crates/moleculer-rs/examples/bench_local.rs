//! Rough local call throughput, single thread.
//!
//! Run with `cargo run --release --example bench_local`.

use std::time::Instant;

use moleculer_rs::prelude::*;

const CALLS: u32 = 1_000_000;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let echo = Service::new("echo").action(Action::new("reply", |ctx: Context| async move {
        Ok(ctx.params)
    }));
    let broker = ServiceBroker::builder().service(echo).build();
    broker.start().await?;

    let started = Instant::now();
    for _ in 0..CALLS {
        broker.call("echo.reply", json!({ "a": 5 })).await?;
    }
    let elapsed = started.elapsed();
    println!(
        "{CALLS} local calls in {elapsed:.2?}: {:.0} calls/s, {:.0} ns/call",
        f64::from(CALLS) / elapsed.as_secs_f64(),
        elapsed.as_nanos() as f64 / f64::from(CALLS)
    );
    broker.stop().await
}
