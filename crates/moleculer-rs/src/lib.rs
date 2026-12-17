#![doc = include_str!("../README.md")]

//!
//! # Running a service binary
//!
//! What `moleculer-runner` does for a Node.js project takes three calls here. [`init_logging`]
//! (feature `logging`) prints logs at the level of `LOGLEVEL` or `RUST_LOG`.
//! [`BrokerBuilderEnv::from_env`] reads the runner's variables (`NODEID`, `NAMESPACE`,
//! `TRANSPORTER`, `SERIALIZER`, `REQUESTTIMEOUT`, `CIRCUITBREAKER_ENABLED`, ..., or
//! `MOL_<PATH>` for any option) into a broker builder, and [`transporter_from_url`] makes the
//! transporter that a URL such as `nats://localhost:4222` names. Add the services, then
//! [`ServiceBroker::run`] starts the broker and stops it on Ctrl+C or SIGTERM.
//!
//! ```no_run
//! # async fn run() -> moleculer_rs::Result<()> {
//! use moleculer_rs::{BrokerBuilderEnv, BrokerBuilder};
//!
//! # #[cfg(feature = "logging")]
//! moleculer_rs::init_logging()?;
//! BrokerBuilder::from_env()?.build().run().await
//! # }
//! ```

mod env;
#[cfg(feature = "logging")]
mod logging;
mod transporter;

pub use env::BrokerBuilderEnv;
#[cfg(feature = "logging")]
pub use logging::init_logging;
pub use moleculer_rs_core::*;
pub use transporter::{AnyTransporter, transporter_from_url};

#[cfg(feature = "macros")]
pub use moleculer_rs_macros::service;

/// NATS transporter.
#[cfg(feature = "nats")]
pub use moleculer_rs_transporter_nats as nats;

/// MQTT transporter.
#[cfg(feature = "mqtt")]
pub use moleculer_rs_transporter_mqtt as mqtt;

/// AMQP 0-9-1 (RabbitMQ) transporter.
#[cfg(feature = "amqp")]
pub use moleculer_rs_transporter_amqp as amqp;
#[cfg(feature = "amqp10")]
pub use moleculer_rs_transporter_amqp10 as amqp10;
/// HTTP API gateway, like moleculer-web.
#[cfg(feature = "web")]
pub use moleculer_rs_web as web;

/// Kafka transporter.
#[cfg(feature = "kafka")]
pub use moleculer_rs_transporter_kafka as kafka;

/// Redis transporter.
#[cfg(feature = "redis")]
pub use moleculer_rs_transporter_redis as redis;

/// TCP transporter with gossip discovery.
#[cfg(feature = "tcp")]
pub use moleculer_rs_transporter_tcp as tcp;

/// Compression and encryption transporter wrappers.
#[cfg(any(feature = "compression", feature = "encryption"))]
pub use moleculer_rs_transmit as transmit;

/// OpenTelemetry exporter for Moleculer spans.
#[cfg(feature = "otel")]
pub use moleculer_rs_otel as otel;

/// Zipkin, NewRelic and Datadog tracing exporters.
#[cfg(feature = "tracing-exporters")]
pub use moleculer_rs_tracing_exporters as tracing_exporters;

/// Redis cacher.
#[cfg(feature = "redis-cacher")]
pub use moleculer_rs_cacher_redis as redis_cacher;

/// Prometheus metrics reporter.
#[cfg(feature = "prometheus")]
pub use moleculer_rs_metrics_prometheus as prometheus;

/// etcd3 discoverer.
#[cfg(feature = "etcd")]
pub use moleculer_rs_discoverer_etcd as etcd;

/// Console, CSV and StatsD metrics reporters.
#[cfg(feature = "metrics-reporters")]
pub use moleculer_rs_metrics_reporters as reporters;

/// Common imports.
pub mod prelude {
    pub use moleculer_rs_core::{
        Action, CallOptions, Context, Error, Event, EventOptions, Map, Result, Service,
        ServiceBroker, Value, json,
    };

    #[cfg(feature = "macros")]
    pub use moleculer_rs_macros::service;
}
