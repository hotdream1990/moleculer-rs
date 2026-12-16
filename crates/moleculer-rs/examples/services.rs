//! Service features: mixins, hooks, params validation, dependencies, internal events,
//! `$node.health`, `mcall` and graceful stop.
//!
//! Run with `cargo run --example services`.

use std::time::Duration;

use moleculer_rs::prelude::*;

struct Greeter;

#[service(name = "greeter", dependencies = ["math"])]
impl Greeter {
    #[action(params = r#"{ "name": "string|min:2" }"#)]
    async fn hello(&self, ctx: Context) -> Result<String> {
        Ok(format!(
            "Hello, {}!",
            ctx.params["name"].as_str().unwrap_or_default()
        ))
    }

    #[after("*")]
    async fn shout(&self, _ctx: Context, res: Value) -> Result<Value> {
        Ok(json!(res.as_str().unwrap_or_default().to_uppercase()))
    }

    #[event("$services.changed")]
    async fn changed(&self, ctx: Context) -> Result<()> {
        println!("$services.changed {}", ctx.params);
        Ok(())
    }
}

/// A reusable piece: an action and a hook every service using it gets.
fn audited() -> Service {
    Service::new("audit")
        .settings(json!({ "audit": true, "secret": "s3cret", "$secureSettings": ["secret"] }))
        .action(Action::new("version", |_ctx| async { Ok("1.0") }))
        .before("*", |ctx: Context| async move {
            println!("audit: {}", ctx.action.as_deref().unwrap_or_default());
            Ok(ctx)
        })
}

#[tokio::main]
async fn main() -> Result<()> {
    let math = Service::new("math")
        .mixin(audited())
        .action(
            Action::new("add", |ctx: Context| async move {
                Ok(ctx.params["a"].as_f64().unwrap_or_default()
                    + ctx.params["b"].as_f64().unwrap_or_default())
            })
            .params(json!({ "a": "number", "b": { "type": "number", "convert": true } })),
        )
        .action(Action::new("div", |ctx: Context| async move {
            let b = ctx.params["b"].as_f64().unwrap_or_default();
            if b == 0.0 {
                return Err(Error::client("Division by zero", "DIV_ZERO"));
            }
            Ok(ctx.params["a"].as_f64().unwrap_or_default() / b)
        }))
        .error("div", |_ctx, err: Error| async move {
            println!("recovered from {}", err.message);
            Ok(0)
        })
        .event(
            Event::new("tick", |ctx: Context| async move {
                println!("debounced tick {}", ctx.params);
                Ok(())
            })
            .debounce(Duration::from_millis(50)),
        );

    let broker = ServiceBroker::builder()
        .node_id("services-node")
        .tracking(Duration::from_secs(2))
        .service(math)
        .service(Greeter)
        .build();
    broker.start().await?;

    println!(
        "{}",
        broker
            .call("greeter.hello", json!({ "name": "Ann" }))
            .await?
    );
    let invalid = broker.call("greeter.hello", json!({ "name": "A" })).await;
    if let Err(err) = invalid {
        println!("validation: {err} {}", err.data.clone().unwrap_or_default());
    }
    println!(
        "add with convert: {}",
        broker.call("math.add", json!({ "a": 1, "b": "2" })).await?
    );
    println!(
        "div by zero: {}",
        broker.call("math.div", json!({ "a": 1, "b": 0 })).await?
    );
    println!(
        "mixin action: {}",
        broker.call("math.version", json!({})).await?
    );

    let both = broker
        .mcall([
            ("math.add", json!({ "a": 1, "b": 2 })),
            ("math.version", json!({})),
        ])
        .await?;
    println!("mcall: {both:?}");

    for i in 0..5 {
        broker.emit("tick", json!(i)).await?;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    let services = broker
        .call("$node.services", json!({ "skipInternal": true }))
        .await?;
    println!("math settings: {}", services[0]["settings"]);
    let health = broker.call("$node.health", json!({})).await?;
    println!(
        "health: cpu cores {}, os {}",
        health["cpu"]["cores"], health["os"]["platform"]
    );
    broker.stop().await
}
