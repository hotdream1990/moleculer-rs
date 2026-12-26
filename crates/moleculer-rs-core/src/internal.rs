// Ported from moleculerjs/moleculer src/internals.js and src/registry/*-catalog.js (list)

use std::{sync::Arc, time::Duration};

use serde_json::{Value, json};

use crate::{
    Action, BrokerOptions, CacheOptions, Context, Error, HandlerTracing, Service, ServiceBroker,
    action::{BulkheadOptions, CircuitBreakerOptions, RetryOptions},
    registry::ServiceEntry,
    transit::describe,
};

/// An action of `$node`, as Moleculer defines them: no cache, no span, params checked and
/// converted by the schema.
fn node_action<F, Fut, R>(name: &str, params: Value, handler: F) -> Action
where
    F: Fn(Context) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = crate::Result<R>> + Send + 'static,
    R: Into<Value>,
{
    let action = Action::new(name, handler)
        .tracing(HandlerTracing::Off)
        .cache(CacheOptions {
            enabled: false,
            ..CacheOptions::new()
        });
    match params {
        Value::Null => action,
        schema => action.params(schema),
    }
}

/// `{ name: { type: "boolean", optional: true, convert: true, default } }` for each flag.
fn flags(list: &[(&str, bool)]) -> Value {
    let rule = |default| json!({ "type": "boolean", "optional": true, "convert": true, "default": default });
    list.iter()
        .map(|(name, default)| (name.to_string(), rule(*default)))
        .collect::<serde_json::Map<_, _>>()
        .into()
}

/// A param that is a string or a list of strings.
fn strings() -> Value {
    json!({
        "type": "multi",
        "optional": true,
        "rules": [{ "type": "string" }, { "type": "array", "items": "string" }],
    })
}

/// The `$node` service: what this node knows about the cluster.
pub(crate) fn node_service() -> Service {
    let list = flags(&[("withServices", false), ("onlyAvailable", false)]);
    let services = flags(&[
        ("onlyLocal", false),
        ("skipInternal", false),
        ("withActions", false),
        ("withEvents", false),
        ("onlyAvailable", false),
        ("grouping", true),
    ]);
    let endpoints = flags(&[
        ("onlyLocal", false),
        ("skipInternal", false),
        ("withEndpoints", false),
        ("onlyAvailable", false),
    ]);
    let metrics = json!({ "types": strings(), "includes": strings(), "excludes": strings() });
    Service::new("$node")
        .action(node_action("list", list, |ctx: Context| async move {
            let p = &ctx.params;
            let only_available = flag(p, "onlyAvailable", false);
            Ok(ctx
                .broker
                .node_list(only_available, flag(p, "withServices", false)))
        }))
        .action(node_action(
            "services",
            services,
            |ctx: Context| async move { Ok(service_list(&ctx)) },
        ))
        .action(node_action(
            "actions",
            endpoints.clone(),
            |ctx: Context| async move { Ok(endpoint_list(&ctx, false)) },
        ))
        .action(node_action(
            "events",
            endpoints,
            |ctx: Context| async move { Ok(endpoint_list(&ctx, true)) },
        ))
        .action(node_action(
            "health",
            json!(null),
            |_ctx: Context| async move { Ok(crate::health::status()) },
        ))
        .action(node_action(
            "options",
            json!({}),
            |ctx: Context| async move { Ok(options(&ctx.broker)) },
        ))
        .action(node_action("metrics", metrics, |ctx: Context| async move {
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

/// `$node.options`: the broker settings in Moleculer's option names. Moleculer's logger,
/// REPL and process signal options have no counterpart here and are left out.
fn options(broker: &ServiceBroker) -> Value {
    let o = broker.options();
    let ms = |d: Duration| d.as_millis() as u64;
    // Disabled features still show their defaults, as Moleculer's merged options do.
    let r = RetryOptions::default().merged(o);
    let c = CircuitBreakerOptions::default().merged(o);
    let b = BulkheadOptions::default().merged(o);
    let mut registry = json!({
        "strategy": o.strategy.name(),
        "preferLocal": o.prefer_local,
        "stopDelay": ms(o.stop_delay),
        "discoverer": discoverer(o),
    });
    if let Some(strategy_options) = o.strategy.options_info() {
        registry["strategyOptions"] = strategy_options;
    }
    json!({
        "nodeID": o.node_id,
        "namespace": o.namespace,
        "transporter": broker.transporter_name(),
        "serializer": broker.serializer_name(),
        "cacher": broker.cacher().map(|c| short_name(c.type_name())),
        "requestTimeout": o.request_timeout.map_or(0, ms),
        "retryPolicy": { "enabled": r.enabled, "retries": r.retries, "delay": ms(r.delay), "maxDelay": ms(r.max_delay), "factor": r.factor },
        "contextParamsCloning": false,
        "maxCallLevel": o.max_call_level,
        "heartbeatInterval": o.heartbeat_interval.as_secs_f64(),
        "heartbeatTimeout": o.heartbeat_timeout.as_secs_f64(),
        "tracking": { "enabled": o.tracking, "shutdownTimeout": ms(o.shutdown_timeout) },
        "disableBalancer": o.disable_balancer,
        "registry": registry,
        "circuitBreaker": { "enabled": c.enabled, "threshold": c.threshold, "windowTime": c.window_time.as_secs_f64(), "minRequestCount": c.min_request_count, "halfOpenTime": ms(c.half_open_time) },
        "bulkhead": { "enabled": b.enabled, "concurrency": b.concurrency, "maxQueueSize": b.max_queue_size },
        "transit": {
            "maxQueueSize": o.max_queue_size,
            "maxChunkSize": o.max_chunk_size,
            "disableReconnect": o.disable_reconnect,
            "disableVersionCheck": o.disable_version_check,
            "serviceChangedDebounceTime": ms(o.service_changed_debounce_time),
        },
        "validator": o.validator,
        "metrics": { "enabled": broker.metrics().is_some() },
        "tracing": { "enabled": broker.tracer().is_some() },
        "internalServices": o.internal_services,
        "internalMiddlewares": true,
        "dependencyInterval": ms(o.dependency_interval),
        "dependencyTimeout": ms(o.dependency_timeout),
        "hotReload": false,
        "metadata": o.metadata,
        "skipProcessEventRegistration": o.skip_process_event_registration,
        "logLevel": log_level(),
        // Moleculer's hooks and factories, as the JSON of an unset one
        "errorRegenerator": null,
        "uidGenerator": null,
        "errorHandler": null,
        "maxSafeObjectSize": null,
    })
}

/// `registry.discoverer`: `"Local"`, or its options when they are not the defaults.
fn discoverer(o: &BrokerOptions) -> Value {
    let defaults = BrokerOptions::default();
    let default = !o.disable_heartbeat_checks
        && !o.disable_offline_node_removing
        && o.clean_offline_nodes_timeout == defaults.clean_offline_nodes_timeout;
    if default {
        return json!("Local");
    }
    json!({
        "type": "Local",
        "options": {
            "disableHeartbeatChecks": o.disable_heartbeat_checks,
            "disableOfflineNodeRemoving": o.disable_offline_node_removing,
            "cleanOfflineNodesTimeout": o.clean_offline_nodes_timeout.as_secs_f64(),
        },
    })
}

/// The most verbose level that the `tracing` subscriber of the process lets through; `None` when
/// nothing is logged.
fn log_level() -> Option<String> {
    let level = tracing::level_filters::LevelFilter::current();
    level.into_level().map(|l| l.as_str().to_ascii_lowercase())
}

/// The type name without its path and generics, e.g. `MemoryCacher`.
pub(crate) fn short_name(full: &str) -> &str {
    let plain = full.split('<').next().unwrap_or(full);
    plain.rsplit("::").next().unwrap_or(plain)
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
    // Services of a node that left are gone from the registry, so every one is available.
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
            // The list shows the actions and events of all the nodes that run the service.
            if with_actions || with_events {
                let info = describe(svc);
                if with_actions {
                    add_missing(&mut item["actions"], info.actions, |_| true);
                }
                if with_events {
                    add_missing(&mut item["events"], info.events, |name| {
                        !name.starts_with('$')
                    });
                }
            }
            continue;
        }
        let (local, node_id) = (svc.local, svc.node_id.clone());
        let info = describe(svc);
        let mut item = json!({
            "name": info.name,
            "fullName": info.full_name,
            "settings": info.settings,
            "metadata": info.metadata,
            "local": local,
            "available": true,
        });
        // An unversioned service has no `version` key, as in Moleculer's JSON answers.
        if !info.version.is_null() {
            item["version"] = info.version;
        }
        match grouping {
            true => item["nodes"] = json!([node_id]),
            false => item["nodeID"] = json!(node_id),
        }
        if with_actions {
            item["actions"] = Value::Object(info.actions);
        }
        if with_events {
            // As in Moleculer, internal event handlers are left out.
            let events = info
                .events
                .into_iter()
                .filter(|(name, _)| !name.starts_with('$'));
            item["events"] = Value::Object(events.collect());
        }
        list.push(item);
    }
    Value::Array(list)
}

/// Adds the entries `item` lacks, as Moleculer merges the actions of a service on many nodes.
fn add_missing(
    item: &mut Value,
    more: serde_json::Map<String, Value>,
    keep: impl Fn(&str) -> bool,
) {
    let Some(map) = item.as_object_mut() else {
        return;
    };
    for (name, def) in more {
        if keep(&name) && !map.contains_key(&name) {
            map.insert(name, def);
        }
    }
}

/// One action, or one event of a group, with the nodes that have it.
struct Row {
    name: Arc<str>,
    group: Option<Arc<str>>,
    /// Definition of the first endpoint.
    def: Value,
    /// Node and whether the endpoint is usable: its circuit is not open.
    endpoints: Vec<(Arc<str>, bool)>,
    has_local: bool,
}

/// `$node.actions`, or `$node.events` when `events` is set.
fn endpoint_list(ctx: &Context, events: bool) -> Value {
    let p = &ctx.params;
    let only_local = flag(p, "onlyLocal", false);
    let only_available = flag(p, "onlyAvailable", false);
    let skip_internal = flag(p, "skipInternal", false);
    let with_endpoints = flag(p, "withEndpoints", false);
    let mut rows: Vec<Row> = Vec::new();
    for svc in ctx.broker.registry().services() {
        for (name, group, def, usable) in endpoints(&svc, events) {
            let found = rows.iter().position(|r| r.name == name && r.group == group);
            let at = found.unwrap_or_else(|| {
                let row = Row {
                    name,
                    group,
                    def,
                    endpoints: Vec::new(),
                    has_local: false,
                };
                rows.push(row);
                rows.len() - 1
            });
            rows[at].endpoints.push((svc.node_id.clone(), usable));
            rows[at].has_local |= svc.local;
        }
    }
    let key = if events { "event" } else { "action" };
    let mut list = Vec::new();
    for row in rows {
        let available = row.endpoints.iter().any(|(_, usable)| *usable);
        let hidden = (skip_internal && row.name.starts_with('$'))
            || (only_local && !row.has_local)
            || (only_available && !available);
        if hidden {
            continue;
        }
        let mut item = json!({
            "name": row.name,
            "count": row.endpoints.len(),
            "hasLocal": row.has_local,
            "available": available,
            key: row.def,
        });
        if let Some(group) = &row.group {
            item["group"] = json!(group);
        }
        if with_endpoints {
            let endpoints = row.endpoints.iter().map(
                |(node, usable)| json!({ "nodeID": node, "state": usable, "available": true }),
            );
            item["endpoints"] = endpoints.collect();
        }
        list.push(item);
    }
    Value::Array(list)
}

/// One action or event of a service: name, event group, published definition, and whether the
/// endpoint can be called.
type EndpointItem = (Arc<str>, Option<Arc<str>>, Value, bool);

/// The actions or events of a service.
fn endpoints(svc: &ServiceEntry, events: bool) -> Vec<EndpointItem> {
    let info = describe(svc.clone());
    let def = |map: &serde_json::Map<String, Value>, name: &str| map.get(name).cloned();
    match events {
        true => svc
            .events
            .iter()
            .map(|e| {
                let def = def(&info.events, &e.def.name).unwrap_or(Value::Null);
                (e.def.name.clone(), Some(e.def.group.clone()), def, true)
            })
            .collect(),
        false => svc
            .actions
            .iter()
            .map(|a| {
                let def = def(&info.actions, &a.def.name).unwrap_or(Value::Null);
                (a.def.name.clone(), None, def, a.circuit.available())
            })
            .collect(),
    }
}
