// Ported from moleculerjs/moleculer src/metrics/constants.js

//! Names of the built-in metrics.

/// Number of requests.
pub const REQUEST_TOTAL: &str = "moleculer.request.total";
/// Number of active requests.
pub const REQUEST_ACTIVE: &str = "moleculer.request.active";
/// Number of request errors.
pub const REQUEST_ERROR_TOTAL: &str = "moleculer.request.error.total";
/// Request times in milliseconds.
pub const REQUEST_TIME: &str = "moleculer.request.time";
/// Number of requests by context level.
pub const REQUEST_LEVELS: &str = "moleculer.request.levels";
/// Number of received events.
pub const EVENT_RECEIVED_TOTAL: &str = "moleculer.event.received.total";
/// Number of active event executions.
pub const EVENT_RECEIVED_ACTIVE: &str = "moleculer.event.received.active";
/// Number of event execution errors.
pub const EVENT_RECEIVED_ERROR_TOTAL: &str = "moleculer.event.received.error.total";
/// Execution time of events in milliseconds.
pub const EVENT_RECEIVED_TIME: &str = "moleculer.event.received.time";
