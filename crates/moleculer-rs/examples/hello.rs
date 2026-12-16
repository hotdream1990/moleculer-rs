//! Local services: a typed action, a nested call and an event.
//!
//! Run with `cargo run --example hello`.

use moleculer_rs::prelude::*;
use serde::Deserialize;

#[derive(Deserialize)]
struct AddParams {
    a: i64,
    b: i64,
}

struct Math;

#[service(name = "math")]
impl Math {
    #[action(timeout = 1000)]
    async fn add(&self, _ctx: Context, p: AddParams) -> Result<i64> {
        Ok(p.a + p.b)
    }

    #[event("math.added")]
    async fn added(&self, ctx: Context) -> Result<()> {
        println!("event math.added: {} (level {})", ctx.params, ctx.level);
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let greeter = Service::new("greeter").action(Action::new("hello", |ctx: Context| async move {
        let sum = ctx.call("math.add", json!({ "a": 1, "b": 2 })).await?;
        ctx.emit("math.added", sum.clone()).await?;
        Ok(format!("Hello, 1 + 2 = {sum}"))
    }));

    let broker = ServiceBroker::builder()
        .node_id("hello-node")
        .service(Math)
        .service(greeter)
        .build();

    broker.start().await?;
    println!("{}", broker.call("greeter.hello", ()).await?);
    if let Err(err) = broker.call("math.add", json!({ "a": "x" })).await {
        println!("{err}");
    }
    broker.stop().await
}
