//! Tracing: a nested call produces a tree of spans, printed by the console exporter.
//!
//! Run with `cargo run --example tracing`.

use std::time::Duration;

use moleculer_rs::{ConsoleExporter, Tracing, prelude::*};
use serde::Deserialize;

#[derive(Deserialize)]
struct Order {
    id: u32,
}

struct Orders;

#[service(name = "orders")]
impl Orders {
    #[action]
    async fn create(&self, ctx: Context, order: Order) -> Result<Value> {
        // A custom child span around a step of the handler.
        let span = ctx.start_span("validate order");
        tokio::time::sleep(Duration::from_millis(5)).await;
        span.finish();
        let stock = ctx.call("stock.reserve", json!({ "id": order.id })).await?;
        Ok(json!({ "id": order.id, "stock": stock }))
    }
}

struct Stock;

#[service(name = "stock")]
impl Stock {
    #[action]
    async fn reserve(&self, _ctx: Context, order: Order) -> Result<Value> {
        tokio::time::sleep(Duration::from_millis(10)).await;
        Ok(json!({ "reserved": order.id }))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let broker = ServiceBroker::builder()
        .tracing(Tracing::default().exporter(ConsoleExporter::default()))
        .service(Orders)
        .service(Stock)
        .build();
    broker.start().await?;
    println!(
        "{}",
        broker.call("orders.create", json!({ "id": 7 })).await?
    );
    broker.stop().await
}
