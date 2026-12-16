// Ported from moleculerjs/moleculer src/middlewares/metrics.js

use std::{sync::Arc, time::Instant};

use super::{
    DEFAULT_BUCKETS, DEFAULT_QUANTILES, Metric, MetricKind, MetricOptions, MetricRegistry, Series,
    constants::*,
};
use crate::{
    ActionDef, ActionHandler, BoxFuture, Context, Error, EventDef, EventHandler, Middleware, Result,
};

const REQUEST: [&str; 4] = ["service", "action", "type", "caller"];
const EVENT: [&str; 4] = ["service", "group", "event", "caller"];
const NO_CALLER: &str = "null";

/// Records request and event metrics of local handlers and remote calls.
#[derive(Clone)]
pub(crate) struct MetricsMiddleware {
    request_total: Arc<Metric>,
    request_active: Arc<Metric>,
    request_errors: Arc<Metric>,
    request_time: Arc<Metric>,
    request_levels: Arc<Metric>,
    event_total: Arc<Metric>,
    event_active: Arc<Metric>,
    event_errors: Arc<Metric>,
    event_time: Arc<Metric>,
}

impl MetricsMiddleware {
    pub fn new(registry: &MetricRegistry) -> Self {
        let counter = |name, labels: &[&str], help: &str| {
            let opts = MetricOptions::new(name, MetricKind::Counter);
            registry.register(opts.labels(labels).description(help))
        };
        let gauge = |name, labels: &[&str], help: &str| {
            let opts = MetricOptions::new(name, MetricKind::Gauge);
            registry.register(opts.labels(labels).description(help))
        };
        let time = |name, labels: &[&str], help: &str| {
            let opts = MetricOptions::new(name, MetricKind::Histogram).unit("milliseconds");
            let opts = opts.buckets(&DEFAULT_BUCKETS).quantiles(&DEFAULT_QUANTILES);
            registry.register(opts.labels(labels).description(help))
        };
        let request_errors = [&REQUEST[..], &["errorName", "errorCode", "errorType"]].concat();
        let event_errors = [&EVENT[..], &["errorName", "errorCode", "errorType"]].concat();
        Self {
            request_total: counter(REQUEST_TOTAL, &REQUEST, "Number of requests"),
            request_active: gauge(REQUEST_ACTIVE, &REQUEST, "Number of active requests"),
            request_errors: counter(
                REQUEST_ERROR_TOTAL,
                &request_errors,
                "Number of request errors",
            ),
            request_time: time(REQUEST_TIME, &REQUEST, "Request times in milliseconds"),
            request_levels: counter(
                REQUEST_LEVELS,
                &["level"],
                "Number of requests by context level",
            ),
            event_total: counter(EVENT_RECEIVED_TOTAL, &EVENT, "Number of received events"),
            event_active: gauge(
                EVENT_RECEIVED_ACTIVE,
                &EVENT,
                "Number of active event executions",
            ),
            event_errors: counter(
                EVENT_RECEIVED_ERROR_TOTAL,
                &event_errors,
                "Number of event execution errors",
            ),
            event_time: time(
                EVENT_RECEIVED_TIME,
                &EVENT,
                "Execution time of events in milliseconds",
            ),
        }
    }

    fn action(&self, next: ActionHandler, def: &ActionDef, kind: &'static str) -> ActionHandler {
        let m = self.clone();
        let (service, action) = (def.service.clone(), def.name.clone());
        Arc::new(move |ctx: Context| {
            let caller = ctx.caller.as_deref().unwrap_or(NO_CALLER);
            let values = [
                service.to_string(),
                action.to_string(),
                kind.into(),
                caller.into(),
            ];
            let labels = pairs(&REQUEST, &values);
            m.request_total.increment(&labels, 1.0);
            m.request_levels
                .increment(&[("level", &ctx.level.to_string())], 1.0);
            let (active, time) = (
                m.request_active.series(&labels),
                m.request_time.series(&labels),
            );
            let errors = m.request_errors.clone();
            track(active, time, next(ctx), move |err| {
                record_error(&errors, &REQUEST, &values, err);
            })
        })
    }
}

impl Middleware for MetricsMiddleware {
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        self.action(next, action, "local")
    }

    fn remote_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        self.action(next, action, "remote")
    }

    fn local_event(&self, next: EventHandler, event: &EventDef) -> EventHandler {
        let m = self.clone();
        let (service, group, pattern) = (
            event.service.clone(),
            event.group.clone(),
            event.name.clone(),
        );
        Arc::new(move |ctx: Context| {
            let name = ctx.event.as_ref().map_or(&pattern, |e| &e.name);
            let caller = ctx.caller.as_deref().unwrap_or(NO_CALLER);
            let values = [
                service.to_string(),
                group.to_string(),
                name.to_string(),
                caller.into(),
            ];
            let labels = pairs(&EVENT, &values);
            m.event_total.increment(&labels, 1.0);
            let (active, time) = (m.event_active.series(&labels), m.event_time.series(&labels));
            let errors = m.event_errors.clone();
            track(active, time, next(ctx), move |err| {
                record_error(&errors, &EVENT, &values, err);
            })
        })
    }
}

fn pairs<'a>(names: &[&'a str; 4], values: &'a [String; 4]) -> [(&'a str, &'a str); 4] {
    std::array::from_fn(|i| (names[i], values[i].as_str()))
}

/// Counts the run as active until it finishes or is dropped, then records its time.
fn track<T: Send + 'static>(
    active: Arc<Series>,
    time: Arc<Series>,
    fut: BoxFuture<Result<T>>,
    on_error: impl FnOnce(&Error) + Send + 'static,
) -> BoxFuture<Result<T>> {
    active.add(1.0);
    let guard = Run {
        active,
        time,
        start: Instant::now(),
    };
    Box::pin(async move {
        let _guard = guard;
        let result = fut.await;
        if let Err(err) = &result {
            on_error(err);
        }
        result
    })
}

struct Run {
    active: Arc<Series>,
    time: Arc<Series>,
    start: Instant,
}

impl Drop for Run {
    fn drop(&mut self) {
        self.time
            .observe(self.start.elapsed().as_secs_f64() * 1000.0);
        self.active.add(-1.0);
    }
}

fn record_error(metric: &Metric, names: &[&str; 4], values: &[String; 4], err: &Error) {
    let code = err.code.to_string();
    let mut labels = pairs(names, values).to_vec();
    labels.extend([
        ("errorName", err.name.as_str()),
        ("errorCode", code.as_str()),
        ("errorType", err.kind.as_str()),
    ]);
    metric.increment(&labels, 1.0);
}
