// Ported from the metric registrations of moleculerjs/moleculer src/middlewares/{circuit-breaker,
// bulkhead,retry,fallback,timeout}.js

use std::sync::Arc;

use crate::metrics::{Metric, MetricKind, MetricOptions, MetricRegistry, constants::*};

/// Handles of the fault tolerance metrics. Updated only when metrics are enabled.
pub(crate) struct FaultMetrics {
    pub opened_active: Arc<Metric>,
    pub opened_total: Arc<Metric>,
    pub half_opened_active: Arc<Metric>,
    pub fallback: Arc<Metric>,
    pub retry: Arc<Metric>,
    pub timeout: Arc<Metric>,
    pub request_inflight: Arc<Metric>,
    pub request_queue: Arc<Metric>,
    pub event_inflight: Arc<Metric>,
    pub event_queue: Arc<Metric>,
}

impl FaultMetrics {
    pub fn new(r: &MetricRegistry) -> Self {
        use MetricKind::{Counter, Gauge};
        let define = |kind, name: &str, help: &str, labels: &[&str], rate: bool| {
            let mut opts = MetricOptions::new(name, kind).labels(labels);
            if !help.is_empty() {
                opts = opts.description(help);
            }
            r.register(if rate { opts.rate() } else { opts })
        };
        let cb = ["affectedNodeID", "service", "action"];
        let sa = ["service", "action"];
        Self {
            opened_active: define(
                Gauge,
                CIRCUIT_BREAKER_OPENED_ACTIVE,
                "Number of active opened circuit-breakers",
                &cb,
                false,
            ),
            opened_total: define(
                Counter,
                CIRCUIT_BREAKER_OPENED_TOTAL,
                "Number of opened circuit-breakers",
                &cb,
                false,
            ),
            half_opened_active: define(
                Gauge,
                CIRCUIT_BREAKER_HALF_OPENED_ACTIVE,
                "Number of active half-opened circuit-breakers",
                &cb,
                false,
            ),
            fallback: define(
                Counter,
                REQUEST_FALLBACK_TOTAL,
                "Number of fallbacked requests",
                &sa,
                true,
            ),
            retry: define(
                Counter,
                REQUEST_RETRY_ATTEMPTS_TOTAL,
                "Number of retries",
                &sa,
                true,
            ),
            timeout: define(
                Counter,
                REQUEST_TIMEOUT_TOTAL,
                "Number of timed out requests",
                &sa,
                true,
            ),
            request_inflight: define(
                Gauge,
                REQUEST_BULKHEAD_INFLIGHT,
                "",
                &["action", "service"],
                false,
            ),
            request_queue: define(
                Gauge,
                REQUEST_BULKHEAD_QUEUE_SIZE,
                "",
                &["action", "service"],
                false,
            ),
            event_inflight: define(
                Gauge,
                EVENT_BULKHEAD_INFLIGHT,
                "",
                &["event", "service"],
                false,
            ),
            event_queue: define(
                Gauge,
                EVENT_BULKHEAD_QUEUE_SIZE,
                "",
                &["event", "service"],
                false,
            ),
        }
    }
}
