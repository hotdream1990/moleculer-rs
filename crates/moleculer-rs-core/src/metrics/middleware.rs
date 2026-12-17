// Ported from moleculerjs/moleculer src/middlewares/metrics.js

use std::{sync::Arc, time::Instant};

use super::{
    LabelValue, Metric, MetricKind, MetricRegistry, Series,
    constants::*,
    core::define,
    handles::{ByCaller, Cache, Levels, Runs},
};
use crate::{
    ActionDef, ActionHandler, BoxFuture, Context, Error, EventDef, EventHandler, Middleware, Result,
};

const REQUEST: [&str; 4] = ["service", "action", "type", "caller"];
const EVENT: [&str; 4] = ["service", "group", "event", "caller"];

/// Records request and event metrics of local handlers and remote calls.
#[derive(Clone)]
pub(crate) struct MetricsMiddleware {
    request_total: Arc<Metric>,
    request_active: Arc<Metric>,
    request_errors: Arc<Metric>,
    request_time: Arc<Metric>,
    request_levels: Arc<Metric>,
    levels: Arc<Levels>,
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
            levels: Arc::default(),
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
        let runs = ByCaller::default();
        Arc::new(move |ctx: Context| {
            let caller = ctx.caller.as_deref();
            let (active, time) = runs.begin(caller, || {
                let labels = request_labels(&service, &action, kind, caller);
                Runs::find(
                    [&m.request_total, &m.request_active, &m.request_time],
                    &labels,
                )
            });
            m.levels.count(&m.request_levels, ctx.level);
            let errors = m.request_errors.clone();
            let (service, action, caller) = (service.clone(), action.clone(), ctx.caller.clone());
            track(active, time, next(ctx), move |err| {
                let labels = request_labels(&service, &action, kind, caller.as_deref());
                record_error(&errors, &labels, err);
            })
        })
    }
}

fn request_labels<'a>(
    service: &'a str,
    action: &'a str,
    kind: &'a str,
    caller: Option<&'a str>,
) -> [(&'static str, LabelValue<'a>); 4] {
    [
        ("service", service.into()),
        ("action", action.into()),
        ("type", kind.into()),
        ("caller", caller.into()),
    ]
}

fn event_labels<'a>(
    service: &'a str,
    group: &'a str,
    event: &'a str,
    caller: Option<&'a str>,
) -> [(&'static str, LabelValue<'a>); 4] {
    [
        ("service", service.into()),
        ("group", group.into()),
        ("event", event.into()),
        ("caller", caller.into()),
    ]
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
        let service: Arc<str> = crate::tracer::SpanService::from_full_name(&event.service)
            .name
            .into();
        let (group, pattern) = (event.group.clone(), event.name.clone());
        let by_name: Cache<ByCaller> = Cache::default();
        Arc::new(move |ctx: Context| {
            let name = ctx.event.as_ref().map_or(&pattern, |e| &e.name).clone();
            let caller = ctx.caller.as_deref();
            let (active, time) = by_name.get(&name, Default::default, |runs| {
                runs.begin(caller, || {
                    let labels = event_labels(&service, &group, &name, caller);
                    Runs::find([&m.event_total, &m.event_active, &m.event_time], &labels)
                })
            });
            let errors = m.event_errors.clone();
            let (service, group, caller) = (service.clone(), group.clone(), ctx.caller.clone());
            track(active, time, next(ctx), move |err| {
                let labels = event_labels(&service, &group, &name, caller.as_deref());
                record_error(&errors, &labels, err);
            })
        })
    }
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

fn record_error(metric: &Metric, labels: &[(&str, LabelValue<'_>); 4], err: &Error) {
    let kind = Some(err.kind.as_str()).filter(|k| !k.is_empty());
    let mut all = labels.to_vec();
    all.extend([
        ("errorName", err.name.as_str().into()),
        ("errorCode", LabelValue::from(u32::from(err.code))),
        ("errorType", kind.into()),
    ]);
    metric.series_with(&all).add(1.0);
}
