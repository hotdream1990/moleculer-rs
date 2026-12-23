//! Metrics served in the Prometheus format on http://localhost:3031/metrics.
//!
//! Run with `cargo run --example metrics --features prometheus`.

use std::time::Duration;

use moleculer_rs::{metrics::MetricKind, metrics::MetricOptions, prelude::*};
use moleculer_rs_metrics_prometheus::Prometheus;
use serde::Deserialize;

#[derive(Deserialize)]
struct AddParams {
    a: i64,
    b: i64,
}

struct Math;

#[service(name = "math")]
impl Math {
    #[action]
    async fn add(&self, _ctx: Context, p: AddParams) -> Result<Value> {
        Ok(json!(p.a + p.b))
    }

    #[action]
    async fn fail(&self, _ctx: Context) -> Result<Value> {
        Err(Error::server("boom"))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let broker = ServiceBroker::builder()
        .metrics_reporter(Prometheus::new().port(3031))
        .service(Math)
        .build();
    broker.start().await?;

    let orders = broker.metrics().expect("metrics are enabled").register(
        MetricOptions::new("app.orders.total", MetricKind::Counter)
            .description("Custom orders counter")
            .labels(&["shop"]),
    );
    orders.increment(&[("shop", "main")], 3.0);

    for i in 0..5 {
        broker.call("math.add", json!({ "a": i, "b": 2 })).await?;
    }
    let _ = broker.call("math.fail", json!({})).await;
    broker.emit("demo.emitted", json!({})).await?;
    broker.broadcast_local("demo.local", json!({})).await?;

    println!("metrics on http://localhost:3031/metrics for a few seconds");
    tokio::time::sleep(Duration::from_secs(8)).await;
    broker.stop().await
}
