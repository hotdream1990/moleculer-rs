// Ported from moleculerjs/moleculer src/middlewares/metrics.js

use std::{sync::Arc, time::Instant};

use super::{Metric, MetricKind, MetricRegistry, Series, constants::*, core::define};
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
    pub fn new(r: &MetricRegistry) -> Self {
        use MetricKind::*;
        let request_errors = [&REQUEST[..], &["errorName", "errorCode", "errorType"]].concat();
        let event_errors = [&EVENT[..], &["errorName", "errorCode", "errorType"]].concat();
        let (req, ev, ms) = ("request", "event", "millisecond");
        Self {
            request_total: define(
                r,
                Counter,
                REQUEST_TOTAL,
                "Number of requests",
                req,
                &REQUEST,
                true,
            ),
            request_active: define(
                r,
                Gauge,
                REQUEST_ACTIVE,
                "Number of active requests",
                req,
                &REQUEST,
                false,
            ),
            request_errors: define(
                r,
                Counter,
                REQUEST_ERROR_TOTAL,
                "Number of request errors",
                req,
                &request_errors,
                true,
            ),
            request_time: define(
                r,
                Histogram,
                REQUEST_TIME,
                "Request times in milliseconds",
                ms,
                &REQUEST,
                true,
            ),
            request_levels: define(
                r,
                Counter,
                REQUEST_LEVELS,
                "Number of requests by context level",
                req,
                &["level"],
                false,
            ),
            event_total: define(
                r,
                Counter,
                EVENT_RECEIVED_TOTAL,
                "Number of received events",
                ev,
                &EVENT,
                true,
            ),
            event_active: define(
                r,
                Gauge,
                EVENT_RECEIVED_ACTIVE,
                "Number of active event executions",
                req,
                &EVENT,
                false,
            ),
            event_errors: define(
                r,
                Counter,
                EVENT_RECEIVED_ERROR_TOTAL,
                "Number of event execution errors",
                req,
                &event_errors,
                true,
            ),
            event_time: define(
                r,
                Histogram,
                EVENT_RECEIVED_TIME,
                "Execution time of events in milliseconds",
                ms,
                &EVENT,
                true,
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
        // `event.service.name`: without the version, unlike the actions' full name
        let (service, group, pattern) = (
            crate::tracer::SpanService::from_full_name(&event.service).name,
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
