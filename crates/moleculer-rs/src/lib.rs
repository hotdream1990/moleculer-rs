#![doc = include_str!("../README.md")]

//!
//! # Running a service binary
//!
//! What `moleculer-runner` does for a Node.js project takes three calls here. [`init_logging`]
//! (feature `logging`) prints logs at the level of `LOGLEVEL` or `RUST_LOG`, as text or, with
//! `LOGFORMAT=json`, as JSON lines.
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

/// The version of this crate. `mol init` writes it into the `Cargo.toml` it generates, because
/// the command line tool has a version of its own.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// # Example
///
/// ```
/// use moleculer_rs::{Context, Result, Service, ServiceBroker, Value, json, service};
///
/// struct Users;
///
/// #[service(name = "users")]
/// impl Users {
///     #[started]
///     async fn started(&self, _broker: ServiceBroker) -> Result<()> {
///         Ok(())
///     }
///
///     #[before("*")]
///     async fn check(&self, ctx: Context) -> Result<Context> {
///         Ok(ctx)
///     }
///
///     #[after("get")]
///     async fn wrap(&self, _ctx: Context, res: Value) -> Result<Value> {
///         Ok(json!({ "data": res }))
///     }
///
///     #[action(params = json!({ "id": "number" }))]
///     async fn get(&self, ctx: Context) -> Result<Value> {
///         Ok(ctx.params["id"].clone())
///     }
///
///     #[stopped]
///     async fn stopped(&self, _broker: ServiceBroker) -> Result<()> {
///         Ok(())
///     }
/// }
///
/// let service = Service::from(Users);
/// ```
#[cfg(feature = "macros")]
pub use moleculer_rs_macros::service;

/// NATS transporter.
#[cfg(feature = "nats")]
pub use moleculer_rs_transporter_nats as nats;

/// HTTP API gateway, like moleculer-web.
#[cfg(feature = "web")]
pub use moleculer_rs_web as web;

/// Redis transporter.
#[cfg(feature = "redis")]
pub use moleculer_rs_transporter_redis as redis;

/// TCP transporter with gossip discovery.
#[cfg(feature = "tcp")]
pub use moleculer_rs_transporter_tcp as tcp;

/// Compression and encryption transporter wrappers.
#[cfg(any(feature = "compression", feature = "encryption"))]
pub use moleculer_rs_transmit as transmit;

/// Common imports.
pub mod prelude {
    pub use crate::BrokerBuilderEnv;
    pub use moleculer_rs_core::{
        Action, BrokerBuilder, CallOptions, Context, Error, Event, EventOptions, Map, Result,
        Service, ServiceBroker, Value, json,
    };

    #[cfg(feature = "logging")]
    pub use crate::init_logging;
    #[cfg(feature = "macros")]
    pub use moleculer_rs_macros::service;
}
