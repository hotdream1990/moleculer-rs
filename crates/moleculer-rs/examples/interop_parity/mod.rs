//! Services for the parity checks of `interop/node.js`: event groups, versions, call chains,
//! error classes, mixins, fallbacks and per-action options. Node.js drives them by calling
//! their actions, then looks at what arrived on its side.

mod options;

use std::{sync::Arc, time::Duration};

use moleculer_rs::{Bulkhead, prelude::*};

use crate::check;

type Log = Arc<std::sync::Mutex<Vec<Value>>>;

fn push(log: &Log, item: Value) {
    log.lock().unwrap_or_else(|e| e.into_inner()).push(item);
}

fn drain(log: &Log) -> Value {
    let mut items = log.lock().unwrap_or_else(|e| e.into_inner());
    Value::Array(std::mem::take(&mut *items))
}

fn groups(names: &[&str]) -> EventOptions {
    EventOptions {
        groups: names.iter().map(|g| (*g).to_owned()).collect(),
        ..Default::default()
    }
}

/// Every service of the parity checks.
pub fn services() -> Vec<Service> {
    let mut all = Vec::new();
    all.extend(group_services());
    all.push(chain_service());
    all.push(error_service());
    all.extend(version_services());
    all.push(mixed_service());
    all.extend(options::services());
    all
}

/// Records `{ group, n }` of each event it gets; `group: None` keeps the default group.
fn recorder(name: &str, group: Option<&str>, log: &Log) -> Event {
    let (log, label) = (log.clone(), group.unwrap_or("default").to_owned());
    let event = Event::new(name, move |ctx: Context| {
        let (log, label) = (log.clone(), label.clone());
        async move {
            push(&log, json!({ "group": label, "n": ctx.params["n"] }));
            Ok(())
        }
    });
    match group {
        Some(group) => event.group(group),
        None => event,
    }
}

/// Event groups: handlers with their own group, and actions that emit to Node.js groups.
fn group_services() -> [Service; 2] {
    let log = Log::default();
    let reader = log.clone();
    let main = Service::new("rust-grp")
        .event(recorder("grp.rust", Some("rustgrp"), &log))
        .event(recorder("grp.def", None, &log))
        .action(Action::new("seen", move |_ctx: Context| {
            let log = reader.clone();
            async move { Ok(drain(&log)) }
        }))
        .action(Action::new("emit", |ctx: Context| async move {
            ctx.emit_with("grp.js", json!({ "n": 1 }), groups(&["jsgrp"]))
                .await?;
            ctx.emit_with("grp.js", json!({ "n": 2 }), groups(&["jsother"]))
                .await?;
            let both = groups(&["jsgrp", "jsother"]);
            ctx.emit_with("grp.js", json!({ "n": 3 }), both).await?;
            ctx.emit("grp.js", json!({ "n": 4 })).await?;
            let bc = ctx.broadcast_with("grp.js", json!({ "n": 5 }), groups(&["jsother"]));
            bc.await?;
            // What Node.js sees as `ctx.eventType` and `ctx.eventGroups`.
            ctx.emit("ev.emit", json!({})).await?;
            ctx.broadcast("ev.broadcast", json!({})).await?;
            ctx.emit_with("ev.groups", json!({}), groups(&["js-evt"]))
                .await?;
            Ok(true)
        }));
    let other = Service::new("rust-grp-b").event(recorder("grp.rust", Some("rustother"), &log));
    [main, other]
}

/// What a handler sees of its context.
fn describe(ctx: &Context) -> Value {
    json!({
        "id": &*ctx.id,
        "level": ctx.level,
        "parentID": ctx.parent_id.as_deref(),
        "caller": ctx.caller.as_deref(),
        "requestID": &*ctx.request_id,
    })
}

/// Call chain: what this node sees, and what Node.js sees of a call made from here.
fn chain_service() -> Service {
    Service::new("rust-chain")
        .action(Action::new("inspect", |ctx: Context| async move {
            Ok(describe(&ctx))
        }))
        .action(Action::new("relay", |ctx: Context| async move {
            let js = ctx.call("js-feat.inspect", json!({})).await?;
            Ok(json!({ "rust": describe(&ctx), "js": js }))
        }))
        // Calls itself until the broker's `max_call_level` stops it.
        .action(Action::new("deep", |ctx: Context| async move {
            ctx.call("rust-chain.deep", json!({})).await
        }))
}

/// Errors that Node.js regenerates from their name.
fn error_service() -> Service {
    let slow = Action::new("bulk", |_ctx: Context| async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        Ok(true)
    });
    let bulkhead = Bulkhead {
        concurrency: 1,
        max_queue_size: 1,
        ..Default::default()
    };
    Service::new("rust-err")
        .action(slow.bulkhead(bulkhead))
        .action(Action::new("panic", |ctx: Context| async move {
            if ctx.params["panic"] != json!(false) {
                panic!("rust handler panics");
            }
            Ok(true)
        }))
}

/// `rust-ver` twice: version 2 is `v2.rust-ver`, the version "staging" is `staging.rust-ver`.
fn version_services() -> [Service; 2] {
    let hi = |name: &'static str| Action::new("hi", move |_ctx: Context| async move { Ok(name) });
    [
        Service::new("rust-ver").version(2u32).action(hi("v2")),
        Service::new("rust-ver")
            .version("staging")
            .action(hi("staging")),
    ]
}

/// A mixin and a service that replaces the handler of one of its actions only.
fn mixed_service() -> Service {
    let log = Log::default();
    let reader = log.clone();
    let rule = json!({ "n": "number|integer|min:1" });
    let note = |who: &'static str, log: &Log| {
        let log = log.clone();
        Event::new("mix.ev", move |_ctx: Context| {
            let log = log.clone();
            async move {
                push(&log, json!(who));
                Ok(())
            }
        })
    };
    let base = Service::new("rust-mixin")
        .action(Action::new("act", |_ctx: Context| async { Ok("mixin") }).params(rule))
        .action(Action::new("kept", |_ctx: Context| async { Ok("kept") }))
        .event(note("mixin", &log));
    Service::new("rust-mixed")
        .mixin(base)
        .action(Action::new("act", |_ctx: Context| async { Ok("service") }))
        .action(Action::new("events", move |_ctx: Context| {
            let log = reader.clone();
            async move { Ok(drain(&log)) }
        }))
        .event(note("service", &log))
}

/// The checks that start on this node: calls into versioned Node.js services.
pub async fn checks(broker: &ServiceBroker) {
    let calls = [("v3.js-ver.hi", "v3"), ("beta.js-ver.hi", "beta")];
    for (action, want) in calls {
        let got = broker.call(action, json!({})).await;
        let ok = got.as_ref().ok() == Some(&json!(want));
        check(&format!("JS version name {action}"), ok, &got);
    }
    let bare = broker.call("js-ver.hi", json!({})).await;
    let ok = matches!(&bare, Err(err) if err.name == "ServiceNotFoundError");
    check("JS versioned service needs its version", ok, &bare);
}
