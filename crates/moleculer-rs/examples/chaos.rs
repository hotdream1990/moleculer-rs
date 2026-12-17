//! Rust node of `interop/chaos.sh`: the services `interop/chaos.js` calls, kills and restarts.
//! Same actions as the JS node (`js-echo`), so the driver treats both alike.
//!
//! Run by the script: `chaos <nats-url>`, with NODE_ID, HB_INTERVAL and HB_TIMEOUT (seconds)
//! and SERIALIZER (as the JS names it; needs the `msgpack` and `cbor` features for those).

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use moleculer_rs::{Serializer, nats::Nats, prelude::*};

fn serializer() -> Serializer {
    match std::env::var("SERIALIZER").as_deref() {
        #[cfg(feature = "msgpack")]
        Ok("MsgPack" | "Notepack") => Serializer::MsgPack,
        #[cfg(feature = "cbor")]
        Ok("CBOR") => Serializer::Cbor,
        Ok("JSONExt") => Serializer::JsonExt,
        _ => Serializer::Json,
    }
}

fn secs(var: &str, default: u64) -> Duration {
    let secs = std::env::var(var).ok().and_then(|v| v.parse().ok());
    Duration::from_secs(secs.unwrap_or(default))
}

/// What a failed call looks like to the driver.
fn failure(err: &Error, started: Instant) -> Value {
    let ms = started.elapsed().as_millis() as u64;
    json!({ "ok": false, "ms": ms, "name": err.name, "type": err.kind, "code": err.code })
}

async fn call_through(ctx: Context) -> Result<Value> {
    let p = &ctx.params;
    let timeout = Duration::from_millis(p["timeout"].as_u64().unwrap_or(30_000));
    let opts = CallOptions {
        timeout: Some(timeout),
        ..Default::default()
    };
    let started = Instant::now();
    let res = ctx
        .call_with(
            p["action"].as_str().unwrap_or_default(),
            p["params"].clone(),
            opts,
        )
        .await;
    Ok(match res {
        Ok(value) => {
            json!({ "ok": true, "ms": started.elapsed().as_millis() as u64, "value": value })
        }
        Err(err) => failure(&err, started),
    })
}

/// `n` concurrent calls; each answer must be the params it was sent with.
async fn hammer(ctx: Context) -> Result<Value> {
    let p = &ctx.params;
    let (action, n) = (
        p["action"].as_str().unwrap_or_default().to_owned(),
        p["n"].as_u64().unwrap_or(0),
    );
    let started = Instant::now();
    let calls: Vec<_> = (0..n)
        .map(|i| {
            let (ctx, action) = (ctx.clone(), action.clone());
            tokio::spawn(async move {
                ctx.call(&action, json!({ "i": i }))
                    .await
                    .map(|v| v["i"] == i)
            })
        })
        .collect();
    let (mut ok, mut wrong, mut failed) = (0, 0, 0);
    let mut first = Value::Null;
    for call in calls {
        match call.await {
            Ok(Ok(true)) => ok += 1,
            Ok(Ok(false)) => wrong += 1,
            Ok(Err(err)) => {
                failed += 1;
                first = json!(err.to_string());
            }
            Err(_) => failed += 1,
        }
    }
    let ms = started.elapsed().as_millis() as u64;
    Ok(json!({ "ok": ok, "wrong": wrong, "failed": failed, "first": first, "ms": ms }))
}

/// A text of `size` bytes that needs JSON escapes and multi-byte characters, sent and checked.
async fn big_echo(ctx: Context) -> Result<Value> {
    const UNIT: &str = "Aé日😀\"\\\n\t/";
    let size = ctx.params["size"].as_u64().unwrap_or(0) as usize;
    let text = UNIT.repeat(size.div_ceil(UNIT.len()));
    let started = Instant::now();
    let res = ctx
        .call(
            ctx.params["action"].as_str().unwrap_or_default(),
            json!({ "s": text }),
        )
        .await;
    Ok(match res {
        Ok(v) => {
            json!({ "ok": v["s"] == text, "ms": started.elapsed().as_millis() as u64, "bytes": text.len() })
        }
        Err(err) => failure(&err, started),
    })
}

fn late_service(name: &str) -> Service {
    Service::new(name).action(Action::new("ping", |_ctx: Context| async { Ok("pong") }))
}

#[tokio::main]
async fn main() -> Result<()> {
    let url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "nats://127.0.0.1:4222".into());
    let node_id = std::env::var("NODE_ID").unwrap_or_else(|_| "rs-chaos".into());
    let events = Arc::new(Mutex::new(Vec::<String>::new()));
    let received = Arc::new(AtomicU64::new(0));
    let (log, count) = (events.clone(), received.clone());
    let service = Service::new("rs-echo")
        .action(Action::new(
            "echo",
            |ctx: Context| async move { Ok(ctx.params) },
        ))
        .action(Action::new("ident", |ctx: Context| async move {
            Ok(ctx.broker.node_id().to_owned())
        }))
        .action(Action::new("sleep", |ctx: Context| async move {
            tokio::time::sleep(Duration::from_millis(
                ctx.params["ms"].as_u64().unwrap_or(0),
            ))
            .await;
            Ok(ctx.params)
        }))
        .action(Action::new("callThrough", call_through))
        .action(Action::new("hammer", hammer))
        .action(Action::new("bigEcho", big_echo))
        .action(Action::new("addService", |ctx: Context| async move {
            let name = ctx.params["name"].as_str().unwrap_or("rs-late");
            ctx.broker.add_service(late_service(name)).await?;
            Ok(true)
        }))
        .action(Action::new("addMany", |ctx: Context| async move {
            let (prefix, n) = (
                ctx.params["prefix"].as_str().unwrap_or("rs-many"),
                ctx.params["n"].as_u64().unwrap_or(0),
            );
            for i in 0..n {
                ctx.broker
                    .add_service(late_service(&format!("{prefix}-{i}")))
                    .await?;
            }
            Ok(n)
        }))
        .action(Action::new("removeService", |ctx: Context| async move {
            ctx.broker
                .remove_service(ctx.params["name"].as_str().unwrap_or("rs-late"))
                .await?;
            Ok(true)
        }))
        .action(Action::new("count", move |_ctx: Context| {
            let count = received.clone();
            async move { Ok(count.load(Ordering::Relaxed)) }
        }))
        .action(Action::new("events", move |_ctx: Context| {
            let log = events.clone();
            async move { Ok(json!(log.lock().unwrap().clone())) }
        }))
        .event(
            Event::new("chaos.evt", move |_ctx: Context| {
                count.fetch_add(1, Ordering::Relaxed);
                async { Ok(()) }
            })
            .group("workers"),
        )
        .event(Event::new("$node.*", move |ctx: Context| {
            let node = &ctx.params["node"];
            let line = format!(
                "{}:{}:{}",
                ctx.event.as_ref().map_or("", |e| &*e.name),
                node["id"].as_str().unwrap_or_default(),
                ctx.params
                    .get("unexpected")
                    .or(ctx.params.get("reconnected"))
                    .map_or(String::new(), Value::to_string)
            );
            log.lock().unwrap().push(line);
            async { Ok(()) }
        }));
    let broker = ServiceBroker::builder()
        .node_id(node_id)
        .transporter(Nats::new(url))
        .serializer(serializer())
        .heartbeat_interval(secs("HB_INTERVAL", 1))
        .heartbeat_timeout(secs("HB_TIMEOUT", 3))
        .request_timeout(Duration::from_secs(20))
        .service(service)
        .build();
    broker.run().await
}
