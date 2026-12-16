//! Core of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): broker, services, registry and transit.
//!
//! Use it through the `moleculer-rs` crate.

mod broker;
mod builder;
mod context;
mod dispatch;
mod error;
mod middleware;
mod registry;
mod service;
mod strategy;

pub use broker::{BrokerOptions, ServiceBroker};
pub use builder::BrokerBuilder;
pub use context::{CallOptions, Context, EventInfo, EventOptions, EventType};
pub use error::{Error, ErrorDetails, Result};
pub use middleware::{ActionDef, EventDef, Middleware};
pub use serde_json::{self, Map, Value, json};
pub use service::{Action, ActionHandler, BoxFuture, Event, EventHandler, Hook, Service, Version};
pub use strategy::Strategy;
