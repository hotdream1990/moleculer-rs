// Ported from moleculerjs/moleculer src/internals.js and src/registry/*-catalog.js (list)

use serde_json::{Value, json};

use crate::{
    Action, Bulkhead, CircuitBreaker, Context, Error, RetryPolicy, Service, ServiceBroker,
    Strategy, transit::describe,
};

/// The `$node` service: what this node knows about the cluster.
pub(crate) fn node_service() -> Service {
    Service::new("$node")
        .action(Action::new("list", |ctx: Context| async move {
            let p = &ctx.params;
            let only_available = flag(p, "onlyAvailable", false);
            Ok(ctx
                .broker
                .node_list(only_available, flag(p, "withServices", false)))
        }))
        .action(Action::new("services", |ctx: Context| async move {
            Ok(service_list(&ctx))
        }))
        .action(Action::new("actions", |ctx: Context| async move {
            Ok(endpoint_list(&ctx, false))
        }))
        .action(Action::new("events", |ctx: Context| async move {
            Ok(endpoint_list(&ctx, true))
        }))
        .action(Action::new("health", |_ctx: Context| async move {
            Ok(crate::health::status())
        }))
        .action(Action::new("options", |ctx: Context| async move {
            Ok(options(&ctx.broker))
        }))
        .action(Action::new("metrics", |ctx: Context| async move {
            let Some(metrics) = ctx.broker.metrics() else {
                return Err(Error::client(
                    "Metrics feature is disabled",
                    "METRICS_DISABLED",
                ));
            };
            let filter = crate::metrics::MetricFilter::from_params(&ctx.params);
            Ok(metrics.list(&filter))
        }))
}

/// `$node.options`: the broker settings in Moleculer's option names.
fn options(broker: &ServiceBroker) -> Value {
    let o = broker.options();
    let ms = |d: std::time::Duration| d.as_millis() as u64;
    let strategy = match &o.strategy {
        Strategy::RoundRobin => "RoundRobin",
        Strategy::Random => "Random",
        Strategy::CpuUsage(_) => "CpuUsage",
        Strategy::Latency(_) => "Latency",
        Strategy::Shard(_) => "Shard",
    };
    // Disabled features still show their defaults, as Moleculer's merged options do.
    let r = o.retry_policy.unwrap_or(RetryPolicy {
        enabled: false,
        ..RetryPolicy::default()
    });
    let c = o.circuit_breaker.unwrap_or(CircuitBreaker {
        enabled: false,
        ..CircuitBreaker::default()
    });
    let b = o.bulkhead.unwrap_or(Bulkhead {
        enabled: false,
        ..Bulkhead::default()
    });
    json!({
        "nodeID": o.node_id,
        "namespace": o.namespace,
        "requestTimeout": o.request_timeout.map_or(0, ms),
        "retryPolicy": { "enabled": r.enabled, "retries": r.retries, "delay": ms(r.delay), "maxDelay": ms(r.max_delay), "factor": r.factor },
        "contextParamsCloning": false,
        "maxCallLevel": o.max_call_level,
        "heartbeatInterval": o.heartbeat_interval.as_secs_f64(),
        "heartbeatTimeout": o.heartbeat_timeout.as_secs_f64(),
        "tracking": { "enabled": o.tracking, "shutdownTimeout": ms(o.shutdown_timeout) },
        "disableBalancer": o.disable_balancer,
        "registry": { "strategy": strategy, "preferLocal": o.prefer_local, "stopDelay": ms(o.stop_delay) },
        "circuitBreaker": { "enabled": c.enabled, "threshold": c.threshold, "windowTime": c.window_time.as_secs_f64(), "minRequestCount": c.min_request_count, "halfOpenTime": ms(c.half_open_time) },
        "bulkhead": { "enabled": b.enabled, "concurrency": b.concurrency, "maxQueueSize": b.max_queue_size },
        "transit": {
            "maxQueueSize": o.max_queue_size,
            "maxChunkSize": o.max_chunk_size,
            "disableReconnect": false,
            "disableVersionCheck": o.disable_version_check,
        },
        "metrics": { "enabled": broker.metrics().is_some() },
        "tracing": { "enabled": broker.tracer().is_some() },
        "internalServices": true,
        "dependencyTimeout": ms(o.dependency_timeout),
        "metadata": o.metadata,
    })
}

/// Boolean param, also accepting `"true"` like Moleculer's `convert: true`.
fn flag(params: &Value, key: &str, default: bool) -> bool {
    match &params[key] {
        Value::Bool(b) => *b,
        Value::String(s) => s == "true",
        _ => default,
    }
}

fn service_list(ctx: &Context) -> Value {
    let p = &ctx.params;
    let only_local = flag(p, "onlyLocal", false);
    let skip_internal = flag(p, "skipInternal", false);
    let (with_actions, with_events) = (flag(p, "withActions", false), flag(p, "withEvents", false));
    let grouping = flag(p, "grouping", true);
    let mut list: Vec<Value> = Vec::new();
    for svc in ctx.broker.registry().services() {
        if (only_local && !svc.local) || (skip_internal && svc.raw_name.starts_with('$')) {
            continue;
        }
        let existing = list
            .iter_mut()
            .find(|item| grouping && item["fullName"] == *svc.name);
        if let Some(item) = existing {
            if let Some(nodes) = item["nodes"].as_array_mut() {
                nodes.push(json!(svc.node_id));
            }
            continue;
        }
        let (local, node_id) = (svc.local, svc.node_id.clone());
        let info = describe(svc);
        let mut item = json!({
            "name": info.name,
            "version": info.version,
            "fullName": info.full_name,
            "settings": info.settings,
            "metadata": info.metadata,
            "local": local,
            "available": true,
        });
        match grouping {
            true => item["nodes"] = json!([node_id]),
            false => item["nodeID"] = json!(node_id),
        }
        if with_actions {
            item["actions"] = Value::Object(info.actions);
        }
        if with_events {
            item["events"] = Value::Object(info.events);
        }
        list.push(item);
    }
    Value::Array(list)
}

/// `$node.actions`, or `$node.events` when `events` is set.
fn endpoint_list(ctx: &Context, events: bool) -> Value {
    let p = &ctx.params;
    let only_local = flag(p, "onlyLocal", false);
    let skip_internal = flag(p, "skipInternal", false);
    let with_endpoints = flag(p, "withEndpoints", false);
    let mut list: Vec<Value> = Vec::new();
    for svc in ctx.broker.registry().services() {
        let info = describe(svc.clone());
        let defs = if events { info.events } else { info.actions };
        for (name, def) in defs {
            if skip_internal && name.starts_with('$') {
                continue;
            }
            let key = if events { "event" } else { "action" };
            let pos = list
                .iter()
                .position(|i| i["name"] == *name && i[key] == def);
            let item = match pos {
                Some(i) => &mut list[i],
                None => {
                    let mut item = json!({
                        "name": name,
                        "count": 0,
                        "hasLocal": false,
                        "available": true,
                        key: def,
                        "endpoints": [],
                    });
                    if events {
                        item["group"] = def["group"].clone();
                    }
                    list.push(item);
                    list.last_mut().expect("just pushed")
                }
            };
            item["count"] = json!(item["count"].as_u64().unwrap_or(0) + 1);
            item["hasLocal"] = json!(item["hasLocal"] == true || svc.local);
            if let Some(endpoints) = item["endpoints"].as_array_mut() {
                let ep = json!({ "nodeID": svc.node_id, "state": true, "available": true });
                endpoints.push(ep);
            }
        }
    }
    list.retain(|item| !only_local || item["hasLocal"] == true);
    if !with_endpoints {
        for item in &mut list {
            item.as_object_mut().map(|o| o.remove("endpoints"));
        }
    }
    Value::Array(list)
}
