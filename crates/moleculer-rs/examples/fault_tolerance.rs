//! Retry, fallback, circuit breaker and bulkhead on one local broker.
//!
//! Run with `cargo run --example fault_tolerance`.

use std::{
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};

use moleculer_rs::{Bulkhead, CircuitBreaker, RetryPolicy, prelude::*};

struct Flaky {
    calls: AtomicU32,
}

#[service(name = "flaky")]
impl Flaky {
    /// Fails twice with a retryable error, then answers.
    #[action]
    async fn unstable(&self, _ctx: Context) -> Result<u32> {
        let n = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
        if n <= 2 {
            return Err(Error::server(format!("attempt {n} failed")));
        }
        Ok(n)
    }

    /// Always fails; the fallback answers instead.
    #[action(fallback = "down_fallback")]
    async fn down(&self, _ctx: Context) -> Result<String> {
        Err(Error::new("always down", 500, "DOWN"))
    }

    async fn down_fallback(&self, _ctx: Context, err: Error) -> Result<String> {
        Ok(format!("fallback for '{}'", err.message))
    }

    #[action]
    async fn slow(&self, _ctx: Context) -> Result<()> {
        tokio::time::sleep(Duration::from_millis(200)).await;
        Ok(())
    }

    #[event("$circuit-breaker.*")]
    async fn circuit(&self, ctx: Context) -> Result<()> {
        let event = ctx.event.as_ref().map_or("", |e| &e.name);
        println!("{event}: {}", ctx.params);
        Ok(())
    }
}

fn outcome(res: Result<Value>) -> String {
    res.map_or_else(|err| err.name.clone(), |v| v.to_string())
}

#[tokio::main]
async fn main() -> Result<()> {
    let broker = ServiceBroker::builder()
        .node_id("fault-node")
        .retry_policy(RetryPolicy {
            delay: Duration::from_millis(50),
            ..Default::default()
        })
        .circuit_breaker(CircuitBreaker {
            min_request_count: 5,
            ..Default::default()
        })
        .bulkhead(Bulkhead {
            concurrency: 1,
            max_queue_size: 1,
            ..Default::default()
        })
        .service(Flaky {
            calls: AtomicU32::new(0),
        })
        .build();
    broker.start().await?;

    println!(
        "retry: {}",
        outcome(broker.call("flaky.unstable", ()).await)
    );

    // Five failures trip the circuit: the sixth call finds no endpoint.
    for i in 1..=6 {
        println!(
            "down #{i}: {}",
            outcome(broker.call("flaky.down", ()).await)
        );
    }

    // One runs, one waits, the third is rejected.
    let no_retry = || CallOptions {
        retries: Some(0),
        ..Default::default()
    };
    let slow = || broker.call_with("flaky.slow", (), no_retry());
    let (a, b, c) = tokio::join!(slow(), slow(), slow());
    println!("bulkhead: {:?}", [a, b, c].map(outcome));

    tokio::time::sleep(Duration::from_millis(50)).await;
    broker.stop().await
}
