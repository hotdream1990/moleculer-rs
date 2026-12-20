// The pool as metrics of the broker's registry, named as Moleculer names its own.

use std::sync::Arc;

use moleculer_rs_core::metrics::{MetricKind, MetricOptions, MetricRegistry, Series};

use crate::watch::Target;

/// Handles of the `moleculer.pg.*` metrics of one pool, labelled with its host, port and database.
pub(crate) struct PoolMetrics {
    pub connected: Arc<Series>,
    pub size: Arc<Series>,
    pub idle: Arc<Series>,
    pub active: Arc<Series>,
    pub acquire_time: Arc<Series>,
    pub acquire_timeout: Arc<Series>,
    pub ping: Arc<Series>,
    pub ping_error: Arc<Series>,
    pub connection_error: Arc<Series>,
}

impl PoolMetrics {
    pub fn new(registry: &MetricRegistry, target: &Target) -> Self {
        use MetricKind::{Counter, Gauge, Histogram};
        let port = target.port.to_string();
        let labels = [
            ("host", target.host.as_str()),
            ("port", port.as_str()),
            ("database", target.database.as_str()),
        ];
        let series = |kind, name: &str, help: &str| {
            let mut opts = MetricOptions::new(name, kind)
                .description(help)
                .labels(&["host", "port", "database"]);
            if kind == Histogram {
                opts = opts
                    .unit("millisecond")
                    .default_buckets()
                    .default_quantiles();
            }
            registry.register(opts).series(&labels)
        };
        Self {
            connected: series(
                Gauge,
                "moleculer.pg.connected",
                "1 while the database answers",
            ),
            size: series(Gauge, "moleculer.pg.pool.size", "Open connections"),
            idle: series(
                Gauge,
                "moleculer.pg.pool.idle",
                "Open connections that are idle",
            ),
            active: series(Gauge, "moleculer.pg.pool.active", "Open connections in use"),
            acquire_time: series(
                Histogram,
                "moleculer.pg.pool.acquire.time",
                "Time to get a connection from `Pg::acquire`, in milliseconds",
            ),
            acquire_timeout: series(
                Counter,
                "moleculer.pg.pool.acquire.timeout.total",
                "Calls through `Pg` that waited out `acquire_timeout`",
            ),
            ping: series(
                Counter,
                "moleculer.pg.ping.total",
                "Pings of idle connections and of the health check",
            ),
            ping_error: series(Counter, "moleculer.pg.ping.error.total", "Failed pings"),
            connection_error: series(
                Counter,
                "moleculer.pg.connection.error.total",
                "Times the database could not be reached",
            ),
        }
    }
}
