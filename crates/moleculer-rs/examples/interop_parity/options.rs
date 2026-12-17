//! Per-action options as other nodes see them: a fallback, retries, strategies, and a service
//! defined like `js-eq` in node.js, whose `$node.*` answers must have the same keys.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use moleculer_rs::{
    Bulkhead, CacheOptions, CircuitBreaker, HandlerTracing, RetryOptions, RetryPolicy,
    ShardOptions, Strategy, Visibility, prelude::*,
};

type Attempts = Arc<Mutex<HashMap<String, u64>>>;

pub fn services() -> [Service; 3] {
    // `shared-eq` runs on the node.js node too, with an action of its own.
    let shared =
        Service::new("shared-eq").action(Action::new("fromRust", |_ctx: Context| async { Ok(1) }));
    [options_service(), equivalent_service(), shared]
}

/// Fails the first `params.fails` attempts of a request, then answers the attempt number. A
/// retry keeps the request ID, so it counts the attempts of one call.
fn flaky(attempts: &Attempts) -> impl Fn(Context) -> std::future::Ready<Result<u64>> + use<> {
    let attempts = attempts.clone();
    move |ctx: Context| {
        let mut seen = attempts.lock().unwrap_or_else(|e| e.into_inner());
        let n = seen.entry(ctx.request_id.to_string()).or_default();
        *n += 1;
        let fails = ctx.params["fails"].as_u64().unwrap_or(0);
        std::future::ready(match *n > fails {
            true => Ok(*n),
            false => Err(Error::server("flaky")),
        })
    }
}

fn options_service() -> Service {
    let attempts = Attempts::default();
    let retry = RetryOptions::new()
        .enabled(true)
        .retries(2)
        .delay(Duration::from_millis(10));
    let broken = Action::new("broken", |_ctx: Context| async {
        Err::<Value, _>(Error::client("broken", "BROKEN"))
    });
    let sharded = Strategy::Shard(ShardOptions {
        key: "id".into(),
        ..Default::default()
    });
    Service::new("rust-opt")
        // A failed handler answers the fallback to a caller on another node.
        .action(
            broken.fallback(|_ctx, err| async move {
                Ok(json!({ "fallback": true, "type": err.kind }))
            }),
        )
        .action(
            Action::new("flaky", flaky(&attempts))
                .strategy(Strategy::Random)
                .retry_policy(retry),
        )
        // `retries` alone does not turn retries on, as in Moleculer.
        .action(
            Action::new("partial", flaky(&attempts)).retry_policy(RetryOptions::new().retries(2)),
        )
        .action(Action::new("sharded", |_ctx: Context| async { Ok(true) }).strategy(sharded))
}

/// `js-eq` of node.js: the same options, so `$node.*` items get the same keys.
fn equivalent_service() -> Service {
    let full = Action::new("full", |_ctx: Context| async { Ok(1) })
        .params(json!({ "n": "number" }))
        .timeout(Duration::from_millis(1000))
        .cache(CacheOptions {
            enabled: false,
            ..CacheOptions::new()
        })
        .visibility(Visibility::Public)
        .bulkhead(Bulkhead {
            concurrency: 2,
            max_queue_size: 3,
            ..Default::default()
        })
        .retry_policy(RetryPolicy {
            retries: 2,
            delay: Duration::from_millis(10),
            ..Default::default()
        })
        .circuit_breaker(CircuitBreaker::default())
        .strategy(Strategy::Random)
        .tracing(HandlerTracing::Off)
        .rest("GET /eq/full")
        .prop("custom", json!({ "x": 1 }));
    let grouped = Event::new("rust-eq.ev", |_ctx: Context| async { Ok(()) })
        .group("g1")
        .params(json!({ "n": "number" }))
        .bulkhead(Bulkhead {
            concurrency: 2,
            max_queue_size: 3,
            ..Default::default()
        })
        .strategy(Strategy::Random)
        .tracing(HandlerTracing::Off);
    Service::new("rust-eq")
        .settings(json!({ "a": 1 }))
        .metadata(json!({ "m": 1 }))
        .action(Action::new("plain", |_ctx: Context| async { Ok(1) }))
        .action(full)
        .event(grouped)
        .event(Event::new("rust-eq.ev2", |_ctx: Context| async { Ok(()) }))
}
